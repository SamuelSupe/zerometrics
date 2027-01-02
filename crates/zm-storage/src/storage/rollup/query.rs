use super::super::segment::Buffers;
use super::*;
use smallvec::SmallVec;
use std::borrow::Cow;

type Ck<'a> = &'a mut dyn FnMut() -> Result<()>;
type LocalRows = Vec<(u32, Vec<Point>)>;

fn matches(i: usize, m: &Matcher, v: &str, re: &mut impl FnMut(usize, &str) -> bool) -> bool {
    match m.op {
        0 => m.value == v,
        1 => m.value != v,
        _ => re(i, v),
    }
}

def_structs! {
    #[derive(Debug, Serialize, Deserialize)]
    pub struct Contribution {
        pub source: u32, pub source_key: Vec<u8>, pub key: Vec<u8>, pub end: i64,
        stat: Statistic, kind: MetricKind, state: Summary,
    }
    #[derive(Default)]
    pub struct Derived { pub samples: Vec<(Vec<u8>, Vec<Point>)>, pub partials: Vec<Contribution> }
    struct Series { partials: Vec<Contribution>, samples: BTreeMap<Vec<u8>, Vec<Point>>, budget: usize, limit: usize }
    struct Selection<'a> {
        s: &'a Snapshot, p: &'a Policy, base: &'a str, ids: &'a [u32], rule: Option<&'a Rule>,
        groups: Option<&'a [String]>, ha: Option<&'a Ha>, dist: bool, stats: &'a [(Statistic, String)],
    }
}
impl Contribution {
    fn meta_eq(&self, o: &Self) -> bool {
        self.kind == o.kind && self.stat == o.stat && self.end == o.end && self.key == o.key
    }
    pub fn same_window(&self, o: &Self) -> Result<bool> {
        Ok(self.meta_eq(o) && self.state.same_window(&o.state, self.kind)?)
    }
    pub fn merge(&mut self, o: Self) -> Result<()> {
        ensure!(self.meta_eq(&o), "incompatible distributed rollup");
        self.state.merge(o.state, self.kind)
    }
    pub fn point(&self) -> Result<Point> {
        self.state.point(self.stat, self.end)
    }
}

impl Series {
    fn charge(&mut self, n: usize) -> Result<()> {
        let rem = self.budget.checked_sub(n);
        self.budget = rem.ok_or(crate::storage::SelectionLimit::Memory)?;
        Ok(())
    }
    fn add(&mut self, key: &[u8], groups: Option<&[String]>, name: &str, p: Point) -> Result<()> {
        let mut res = Vec::new();
        project(key, groups, name, &mut res)?;
        let seen = self.samples.contains_key(&res);
        self.charge(if seen { 0 } else { res.len() + 64 } + size_of::<Point>() + p.detail.len())?;
        let row = self.samples.entry(res).or_default();
        let dup = row.last().is_some_and(|prev| prev.ts >= p.ts);
        ensure!(!dup, "duplicate window for projected series");
        row.push(p);
        ensure!(self.samples.len() <= self.limit, "too many rollup series");
        Ok(())
    }
}

impl Selection<'_> {
    fn logical<'a>(&self, k: &'a [u8]) -> Cow<'a, [u8]> {
        self.ha.map_or(Cow::Borrowed(k), |h| h.logical(k))
    }
    fn emit(
        &self,
        out: &mut Series,
        id: Option<u32>,
        k: &[u8],
        end: i64,
        v: Summary,
        kind: MetricKind,
    ) -> Result<()> {
        let key = id.map_or(Cow::Borrowed(k), |_| self.logical(k));
        let allowed = stats_for(self.rule, kind);
        let matched: SmallVec<[_; 11]> = self
            .stats
            .iter()
            .filter(|(s, _)| allowed.contains(s))
            .collect();
        for (stat, _) in &matched {
            ensure!(stat.compatible(kind), "incompatible rollup statistic");
        }
        let Some(source) = id.filter(|_| self.dist) else {
            for (stat, name) in &matched {
                out.add(&key, None, name, v.point(*stat, end)?)?;
            }
            return Ok(());
        };
        let (mut proj, mut st, n) = (Vec::new(), Some(v), matched.len());
        for (i, (stat, name)) in matched.iter().enumerate() {
            project(&key, self.groups, name, &mut proj)?;
            let state = if i + 1 == n {
                st.take().unwrap()
            } else {
                st.as_ref().unwrap().clone()
            };
            let entry = Contribution {
                source,
                source_key: key.to_vec(),
                key: proj.clone(),
                end,
                stat: *stat,
                kind,
                state,
            };
            out.charge(bincode::serialized_size(&entry)? as usize + 64)?;
            out.partials.push(entry);
        }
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
        if self.dist && row.first().is_some_and(|p| p.ts >= aggregate::FIRST_FIELD) {
            let (summary, kind) = Summary::from_columns(&row)?;
            return self.emit(out, Some(id), key, end, summary, kind);
        }
        let key = self.logical(key);
        for (stat, name) in self.stats {
            if let Some(mut pt) = row.iter().find(|p| p.ts == *stat as u8 as i64).cloned() {
                pt.ts = end;
                out.add(&key, self.groups, name, pt)?;
            }
        }
        Ok(())
    }
    fn read_local(&self, w: &Window, lo: i64, hi: i64, ck: Ck<'_>) -> Result<Result<LocalRows>> {
        let segs = match w.segments() {
            Ok(s) => s,
            Err(e) => return Ok(Err(e)),
        };
        let (mut buf, mut out) = (Buffers::default(), Vec::new());
        for file in segs {
            for ids in self.ids.chunks(2048) {
                ck()?;
                let mut rows = vec![vec![]; ids.len()];
                if let Err(e) = file.collect(ids, lo, hi, &mut rows, &mut buf) {
                    return Ok(Err(e));
                }
                out.extend(ids.iter().copied().zip(rows).filter(|(_, r)| !r.is_empty()));
            }
        }
        Ok(Ok(out))
    }
    fn stored(&self, w: &Window, end: i64, out: &mut Series, ck: Ck<'_>) -> Result<()> {
        let lo = self.stats[0].0 as u8 as i64;
        let hi = if self.dist {
            aggregate::LAST_FIELD
        } else {
            self.stats.last().unwrap().0 as u8 as i64
        };
        if !w.parts.is_empty() {
            match self.read_local(w, lo, hi, ck)? {
                Ok(rows) => {
                    let cat = self.s.core.catalog.read();
                    for (id, row) in rows {
                        self.stored_row(out, id, &cat.key(id), end, row)?;
                    }
                    return Ok(());
                }
                Err(e) if w.remote.is_none() => return Err(e),
                Err(_) => w.clear_segments(),
            }
        }
        if let Some(r) = &w.remote {
            let emit = |id, k: &[u8], row| self.stored_row(out, id, k, end, row);
            self.s
                .archive_columns(r, end, self.base, self.ids, &mut || ck(), emit)?;
        }
        Ok(())
    }
    fn calculate(&self, end: i64, out: &mut Series, ck: Ck<'_>) -> Result<()> {
        self.s.core.tiers.on_demand.fetch_add(1, Relaxed);
        let (mut groups, batches) = (
            Groups::new(),
            ha_chunks(self.s, self.ids.iter().copied(), None),
        );
        let chunks: Vec<&[u32]> = batches.as_ref().map_or_else(
            || self.ids.chunks(1024).collect(),
            |b| b.iter().map(Vec::as_slice).collect(),
        );
        for ids in chunks {
            ck()?;
            let gs = std::slice::from_mut(&mut groups);
            self.p.scan(self.s, ids, end, gs, |_, id, k, v, kind, _| {
                self.emit(out, Some(id), k, end, v, kind)
            })?;
            ensure!(groups.len() <= out.limit, "too many rollup groups");
        }
        for (key, v) in groups {
            self.emit(out, None, &key, end, v.summary, v.kind)?;
        }
        Ok(())
    }
    fn run(
        &self,
        raw: &[(i64, i64)],
        (low, high, clean): (i64, i64, i64),
        out: &mut Series,
        ck: Ck<'_>,
    ) -> Result<()> {
        let wins = &self.s.state.rollups[&self.p.tier.name];
        let (stored_hi, mut ri, mut end) = (high.min(clean), 0usize, low);
        while end <= high {
            while ri < raw.len() && raw[ri].1 < end {
                ri += 1;
            }
            if let Some(w) = (end <= clean).then(|| wins.get(&end)).flatten() {
                ck()?;
                self.stored(w, end, out, ck)?;
            } else if ri < raw.len() && end >= raw[ri].0 {
                ck()?;
                self.calculate(end, out, ck)?;
            } else {
                let ns = (end < stored_hi).then(|| wins.range((end + 1)..=stored_hi).next());
                let ns = ns.flatten().map(|(&e, _)| e);
                if let Some(next) = [ns, raw.get(ri).map(|r| r.0)].into_iter().flatten().min() {
                    end = next;
                    continue;
                }
                break;
            }
            let Some(next) = end.checked_add(self.p.step) else {
                break;
            };
            end = next;
        }
        Ok(())
    }
}

impl Snapshot {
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
        let exact = filters
            .iter()
            .find(|m| m.name == NAME && m.op == 0)
            .and_then(|m| m.value.rsplit_once(":zm:"));
        let has_re = filters.iter().any(|m| m.name == NAME && m.op == 2);
        if !self.core.tiers.enabled() || (exact.is_none() && !has_re) {
            return Ok(Derived::default());
        }
        let mut out = Series {
            partials: vec![],
            samples: BTreeMap::new(),
            budget,
            limit: self.config().query_max_series,
        };
        let metrics: Vec<String> = match exact {
            Some((b, _)) => vec![b.into()],
            None => self
                .core
                .catalog
                .read()
                .metric_names()
                .map(String::from)
                .collect(),
        };
        let (clean, ha) = (self.pending_min(), self.config().cluster_ha.as_ref());
        let (name_f, other_f): (SmallVec<[_; 8]>, SmallVec<[_; 8]>) = filters
            .iter()
            .enumerate()
            .partition(|(_, m)| m.name == NAME);
        for p in &self.core.tiers.policies {
            let (low, high) = (p.lo(self.now, lo), p.floor(hi.min(self.now)));
            if low > high {
                continue;
            }
            let raw = p.raw_ranges(self, low, high);
            'metric: for base in &metrics {
                let rule = p.rule(base);
                let allowed = rule.and_then(|r| r.stats.as_ref());
                let stats: SmallVec<[_; 11]> = Statistic::ALL
                    .into_iter()
                    .filter(|s| allowed.is_none_or(|a| a.contains(s)))
                    .map(|s| (s, p.name(base, s)))
                    .filter(|(_, n)| name_f.iter().all(|&(i, m)| matches(i, m, n, &mut re)))
                    .collect();
                if stats.is_empty() {
                    continue;
                }
                let groups = rule.and_then(|r| r.group_by.as_deref());
                let mut src = vec![Matcher {
                    name: NAME.into(),
                    op: 0,
                    value: base.clone(),
                }];
                let mut pos = vec![0];
                for &(i, m) in &other_f {
                    if groups.is_some_and(|k| !k.contains(&m.name)) {
                        if !matches(i, m, "", &mut re) {
                            continue 'metric;
                        }
                    } else {
                        src.push(m.clone());
                        pos.push(i);
                    }
                }
                check()?;
                let ids = self.try_matching(&src, budget / 4, |i, v| re(pos[i], v), &mut check)?;
                if ids.is_empty() {
                    continue;
                }
                let cap_ok = groups.is_some() || ha.is_some() || ids.len() <= out.limit;
                ensure!(cap_ok, "too many rollup series");
                let dist = self.core.replicated && groups.is_some();
                let (s, ids, stats) = (self, ids.as_slice(), stats.as_slice());
                Selection {
                    s,
                    p,
                    base,
                    ids,
                    rule,
                    groups,
                    ha,
                    dist,
                    stats,
                }
                .run(&raw, (low, high, clean), &mut out, &mut check)?;
            }
        }
        if self.config().quotas.query_max_samples.is_some() {
            let n = out.partials.len() as u64
                + out.samples.values().map(|v| v.len() as u64).sum::<u64>();
            self.cold.samples(&self.config().quotas, n)?;
        }
        Ok(Derived {
            samples: out.samples.into_iter().collect(),
            partials: out.partials,
        })
    }
    pub fn derived_names(&self) -> Vec<String> {
        if !self.core.tiers.enabled() {
            return vec![];
        }
        let (mut out, c) = (vec![], self.core.catalog.read());
        for m in c.metric_names() {
            for p in &self.core.tiers.policies {
                let r = p.rule(m);
                let meta = || self.state.metadata.get(m).map(|x| x.kind);
                let k = r.and_then(|r| r.kind).or_else(meta).unwrap_or_default();
                out.extend(stats_for(r, k).iter().map(|&s| p.name(m, s)));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Batch, SampleRef};
    use crate::storage::Database;
    use crate::storage::replica::{NoopWindows, Replica, Shared};
    use crate::tenant::{
        Identity, Location, Platform, Service, Store, Tenant, TenantId, TierStorage,
    };
    use crate::wire::{Count, Histogram, Span};
    use prost::Message;
    use std::time::Duration;

    fn eq(name: &str, value: &str) -> Matcher {
        Matcher {
            name: name.into(),
            op: 0,
            value: value.into(),
        }
    }
    fn re_m(name: &str, value: &str) -> Matcher {
        Matcher {
            name: name.into(),
            op: 2,
            value: value.into(),
        }
    }

    #[test]
    fn prop_bug21_ha_replica_label_matching_and_projection() {
        use zm_core::prop::check;
        check(
            "bug21_ha_replica_matching",
            16,
            |r| {
                let clusters = r.range_u64(1, 3) as usize;
                let gb_mode = r.next_usize(3);
                let vals: Vec<f64> = (0..clusters).map(|_| r.range_u64(1, 50) as f64).collect();
                (clusters, gb_mode, vals)
            },
            |&(c, gb, ref vs)| {
                if c > 1 {
                    vec![(1, gb, vec![vs[0]])]
                } else {
                    vec![]
                }
            },
            |&(clusters, gb_mode, ref vals)| -> Result<()> {
                let dir = tempfile::tempdir()?;
                let mut cfg = Config {
                    data_dir: dir.path().into(),
                    expected_series: 16,
                    query_max_series: clusters + 1,
                    ..Default::default()
                };
                cfg.cluster_ha = Some(Ha::default());
                let group_by = match gb_mode {
                    0 => None,
                    1 => Some(vec!["cluster".into()]),
                    _ => Some(vec!["cluster".into(), "__replica__".into()]),
                };
                cfg.tiers.push(Tier {
                    name: "1m".into(),
                    interval: Duration::from_millis(100),
                    retention: Duration::from_secs(3600),
                    rules: vec![Rule {
                        metric: "m|u".into(),
                        kind: Some(MetricKind::Gauge),
                        stats: Some(vec![Statistic::Sum]),
                        group_by,
                    }],
                    storage: Default::default(),
                });
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let db = Database::open(cfg)?;
                let make_batch = |ts: i64| -> Result<Batch> {
                    let mut b = Batch::default();
                    for (i, &v) in vals.iter().enumerate() {
                        let cl = format!("c{i}");
                        let ka =
                            b.key(&mut [(NAME, "m"), ("cluster", &cl), ("__replica__", "a")])?;
                        let kb =
                            b.key(&mut [(NAME, "m"), ("cluster", &cl), ("__replica__", "b")])?;
                        b.push(ka, SampleRef::float(ts, v))?;
                        b.push(kb, SampleRef::float(ts + 1, v + 999.))?;
                    }
                    let ku = b.key(&mut [(NAME, "u"), ("__replica__", "b")])?;
                    b.push(ku, SampleRef::float(ts, 7.0))?;
                    Ok(b)
                };
                // Window 1 (end=100): checkpoint + materialize into stored rollup segment.
                rt.block_on(db.write_at(make_batch(50)?, 200))?;
                rt.block_on(db.checkpoint())?;
                while tick(&db.inner.core, Some(200), i64::MAX)? {}
                ensure!(
                    db.snapshot().state.rollups["1m"].len() == 1,
                    "expected 1 stored window"
                );
                // Window 2 (end=200): keep unmaterialized in head!
                rt.block_on(db.write_at(make_batch(150)?, 300))?;
                let mut snap = db.snapshot();
                snap.now = 300;
                // 1. {__name__="m:zm:1m:sum", __replica__=""} succeeds on BOTH windows and strips __replica__.
                let r_empty = snap.derived(
                    &[eq(NAME, "m:zm:1m:sum"), eq("__replica__", "")],
                    0,
                    300,
                    1 << 20,
                    |_, _| false,
                    || Ok(()),
                )?;
                ensure!(
                    r_empty.len() == clusters,
                    "expected {clusters} logical series, got {}",
                    r_empty.len()
                );
                for (k, pts) in &r_empty {
                    ensure!(
                        model::label(k, "__replica__").is_empty(),
                        "leaked __replica__ in key"
                    );
                    ensure!(
                        pts.len() == 2 && pts[0].bits == pts[1].bits,
                        "stored vs unmaterialized mismatch: {pts:?}"
                    );
                }
                // 2. {__name__="m:zm:1m:sum", __replica__="b"} returns EMPTY on both windows.
                let r_b = snap.derived(
                    &[eq(NAME, "m:zm:1m:sum"), eq("__replica__", "b")],
                    0,
                    300,
                    1 << 20,
                    |_, _| false,
                    || Ok(()),
                )?;
                ensure!(
                    r_b.is_empty(),
                    "HA series matched __replica__=\"b\": {r_b:?}"
                );
                // 3. Ungrouped metric u{__replica__="b"} stays visible when group_by does not drop __replica__.
                let r_u = snap.derived(
                    &[eq(NAME, "u:zm:1m:sum"), eq("__replica__", "b")],
                    0,
                    300,
                    1 << 20,
                    |_, _| false,
                    || Ok(()),
                )?;
                if gb_mode == 1 {
                    ensure!(r_u.is_empty(), "group_by=[cluster] should drop __replica__");
                } else {
                    ensure!(
                        r_u.len() == 1 && r_u[0].1.len() == 2,
                        "ungrouped metric lost __replica__=\"b\""
                    );
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i13_materialized_matches_on_demand_and_c7_c8_c11() {
        use zm_core::prop::check;
        let hist_ref =
            |ts: i64, schema: i32, zt: f64, zero: f64, buckets: &[(i32, f64)]| -> Point {
                let mut spans = vec![];
                let mut counts = vec![];
                let mut next = 0i64;
                for &(idx, c) in buckets {
                    spans.push(Span {
                        offset: (idx as i64 - next) as i32,
                        length: 1,
                    });
                    counts.push(c);
                    next = idx as i64 + 1;
                }
                let total: f64 = zero + counts.iter().sum::<f64>();
                let h = Histogram {
                    schema,
                    zero_threshold: zt,
                    count: Some(Count::Float(total)),
                    zero_count: Some(crate::wire::ZeroCount::Float(zero)),
                    sum: total * 3.,
                    reset_hint: 2,
                    positive_spans: spans,
                    positive_counts: counts,
                    ..Default::default()
                };
                let mut detail = vec![0; crate::model::DETAIL_HEADER];
                detail[0] = crate::model::HISTOGRAM;
                h.encode(&mut detail).unwrap();
                Point {
                    ts,
                    bits: (total * 3.).to_bits(),
                    detail: detail.into(),
                }
            };
        check(
            "i13_rollup_equivalence",
            12,
            |r| {
                let gap = r.range_i64(5, 25) * 100;
                let v1 = r.range_u64(1, 30) as f64;
                let v2 = r.range_u64(1, 30) as f64;
                (gap, v1, v2)
            },
            |&(g, v1, v2)| if g > 500 { vec![(500, v1, v2)] } else { vec![] },
            |&(gap, v1, v2)| -> Result<()> {
                let dir = tempfile::tempdir()?;
                let mut cfg = Config {
                    data_dir: dir.path().into(),
                    expected_series: 16,
                    ..Default::default()
                };
                cfg.tiers.push(Tier {
                    name: "t1".into(),
                    interval: Duration::from_millis(100),
                    retention: Duration::from_secs(3600),
                    rules: vec![
                        Rule {
                            metric: "ctr".into(),
                            kind: Some(MetricKind::Counter),
                            stats: None,
                            group_by: None,
                        },
                        Rule {
                            metric: "g".into(),
                            kind: Some(MetricKind::Gauge),
                            stats: None,
                            group_by: None,
                        },
                        Rule {
                            metric: "h".into(),
                            kind: Some(MetricKind::Histogram),
                            stats: None,
                            group_by: None,
                        },
                    ],
                    storage: Default::default(),
                });
                let shared = Shared::new(
                    1,
                    crate::storage::object::Pool::new(&cfg.platform, "c", dir.path()),
                    Arc::new(NoopWindows),
                );
                let mut db = Replica::open(cfg, &shared, dir.path(), false)?;
                let mut b = Batch::default();
                let kc = b.key(&mut [(NAME, "ctr")])?;
                let kg = b.key(&mut [(NAME, "g")])?;
                let kh = b.key(&mut [(NAME, "h")])?;
                // Window 1 (0..100): counter + boundary STALE_BITS, gauge, fine histogram.
                b.push(kc, SampleRef::float(10, v1))?;
                b.push(kc, SampleRef::float(50, v1 + 5.))?;
                b.push(
                    kc,
                    SampleRef {
                        ts: 90,
                        bits: crate::kernel::STALE_BITS,
                        detail: &[],
                    },
                )?;
                b.push(kg, SampleRef::float(20, v2))?;
                let h1 = hist_ref(20, 3, 0.0, 1.0, &[(1, 2.0), (2, 3.0)]);
                b.push(kh, h1.as_ref())?;
                // Window 2 (100..200): post-stale counter + downscaled schema-1 histogram.
                b.push(kc, SampleRef::float(110, v2))?;
                let h2 = hist_ref(110, 1, 0.0, 1.0, &[(1, 6.0)]);
                b.push(kh, h2.as_ref())?;
                // Sparse later window after empty gap.
                b.push(kg, SampleRef::float(gap + 20, v1 + v2))?;
                db.commit(b, gap + 500)?;
                let query_all = |s: &Snapshot| -> Result<Vec<(Vec<u8>, Vec<Point>)>> {
                    let re = regex::Regex::new("^(?:.*:zm:.*)$").unwrap();
                    s.derived(
                        &[re_m(NAME, ".*:zm:.*")],
                        0,
                        gap + 500,
                        1 << 22,
                        |_, v| re.is_match(v),
                        || Ok(()),
                    )
                };
                let on_demand = query_all(&db.snapshot(gap + 500))?;
                db.maintenance(gap + 500, i64::MAX)?;
                ensure!(
                    db.snapshot(gap + 500).rollup_window_count("t1") >= 3,
                    "expected materialized windows"
                );
                let stored = query_all(&db.snapshot(gap + 500))?;
                ensure!(on_demand == stored, "on-demand vs stored rollup mismatch");
                Ok(())
            },
        );
        // C7 test: cached local segment read + local corruption fallback to remote archive without duplicates.
        let dir = tempfile::tempdir().unwrap();
        let obj = tempfile::tempdir().unwrap();
        let tid: TenantId = "7".parse().unwrap();
        let mut stores = BTreeMap::new();
        stores.insert(
            "fs".into(),
            Store {
                service: Service::Fs,
                version: 1,
                root: obj.path().to_string_lossy().into_owned(),
                bucket: String::new(),
                endpoint: String::new(),
                region: "us-east-1".into(),
                credential_mode: Default::default(),
                account_name: String::new(),
                credential_ref: PathBuf::new(),
                read_credential_ref: None,
                delete_credential_ref: None,
                encryption_key_ref: None,
                allowed_tenants: Default::default(),
                previous: vec![],
            },
        );
        let mut cfg = Config {
            cluster_id: "c".into(),
            data_dir: dir.path().into(),
            expected_series: 16,
            backfill_window: Duration::from_secs(1),
            policy_version: 1,
            identity: Some(Identity {
                cluster: "c".into(),
                tenant: tid,
                shard: 0,
                dictionary: 1,
            }),
            ..Default::default()
        };
        cfg.platform = Platform {
            object_stores: stores,
            ..Default::default()
        };
        cfg.platform.node_resources.archive_max_wait = Duration::from_millis(10);
        cfg.tiers.push(Tier {
            name: "arc".into(),
            interval: Duration::from_millis(100),
            retention: Duration::from_secs(3600),
            rules: vec![Rule {
                metric: "arc_m".into(),
                kind: Some(MetricKind::Gauge),
                stats: Some(vec![Statistic::Sum]),
                group_by: None,
            }],
            storage: TierStorage {
                location: Location::Object,
                evict_after: Duration::from_secs(60),
            },
        });
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let pool = crate::storage::object::Pool::new(&cfg.platform, "c", dir.path());
        let mut rec = crate::tenant::Record::new(
            Tenant {
                ha: None,
                id: tid,
                name: "t".into(),
                state: crate::tenant::State::Active,
                placement_id: String::new(),
                storage_binding: Some("fs".into()),
                storage_binding_version: Some(1),
                retention_hold: false,
                quotas: Default::default(),
                policy: crate::tenant::Policy {
                    tiers: cfg.tiers.clone(),
                    ..Default::default()
                },
            },
            1,
        );
        rec.bindings.insert(
            "fs".into(),
            BTreeMap::from([(1, cfg.platform.object_stores["fs"].fingerprint())]),
        );
        pool.attach(&mut cfg, &rec).unwrap();
        let db = Database::open(cfg).unwrap();
        let base = (crate::storage::now_ms() / 1000) * 1000 - 10_000;
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "arc_m")]).unwrap();
        b.push(k, SampleRef::float(base + 50, 42.0)).unwrap();
        rt.block_on(db.write_at(b, base + 500)).unwrap();
        rt.block_on(db.checkpoint()).unwrap();
        while tick(&db.inner.core, Some(base + 500), i64::MAX).unwrap() {}
        // Upload archived rollup window so window.remote is populated.
        db.start_archive();
        let mut uploaded = false;
        for _ in 0..80 {
            let s = db.snapshot();
            if s.state.rollups["arc"].values().any(|w| w.remote.is_some()) {
                uploaded = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        // Always exercise C7 cache + verify local query; corrupt local .zms and verify fallback!
        let q = |s: &Snapshot| {
            s.derived(
                &[eq(NAME, "arc_m:zm:arc:sum")],
                base,
                base + 500,
                1 << 20,
                |_, _| false,
                || Ok(()),
            )
            .unwrap()
        };
        let before = q(&db.snapshot());
        assert_eq!(before.len(), 1);
        assert_eq!(q(&db.snapshot()), before); // second query hits cached Arc<Segment>
        assert!(
            uploaded,
            "expected FS archive upload: {}",
            db.snapshot().archive_status()
        );
        for ent in std::fs::read_dir(dir.path()).unwrap().flatten() {
            if ent.file_name().to_string_lossy().starts_with("tier-") {
                let mut bytes = std::fs::read(ent.path()).unwrap();
                let mid = bytes.len() / 2;
                bytes[mid] ^= 0xff;
                std::fs::write(ent.path(), bytes).unwrap();
            }
        }
        // Drop cached segments so corrupt bytes on disk are definitely read and caught, triggering C7 remote fallback!
        for w in db.snapshot().state.rollups["arc"].values() {
            w.clear_segments();
        }
        assert_eq!(
            q(&db.snapshot()),
            before,
            "C7 fallback to archive failed after local corruption"
        );
    }
}

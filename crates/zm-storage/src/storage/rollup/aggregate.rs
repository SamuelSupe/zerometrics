use super::distribution::Distribution;
use crate::config::Statistic;
use crate::kernel::STALE_BITS;
use crate::model::{MetricKind, Point, SampleRef};
use crate::storage::Selected;
use anyhow::{Context, Result, ensure};

macro_rules! summary_def {
    { $($f:ident : $t:ty => $i:literal, $enc:expr, $dec:expr);+ $(;)? } => {
        #[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
        pub(super) struct Summary { $($f: $t,)+ hist: Option<Box<Distribution>> }
        impl Summary {
            fn words(&self, k: MetricKind) -> [u64; 11] { [k as u64, $(($enc)(self.$f)),+] }
            fn decode_words(r: &[Point], hist: Option<Box<Distribution>>) -> Self { Self { $($f: ($dec)(r[$i].bits),)+ hist } }
        }
    };
}
summary_def! {
    n: u64 => 1, |v: u64| v, |b| b; min: f64 => 2, f64::to_bits, f64::from_bits;
    max: f64 => 3, f64::to_bits, f64::from_bits; sum: f64 => 4, f64::to_bits, f64::from_bits;
    first: f64 => 5, f64::to_bits, f64::from_bits; first_time: i64 => 6, |v: i64| v as u64, |b| b as i64;
    last: f64 => 7, f64::to_bits, f64::from_bits; last_time: i64 => 8, |v: i64| v as u64, |b| b as i64;
    increase: f64 => 9, f64::to_bits, f64::from_bits; resets: u64 => 10, |v: u64| v, |b| b;
}

fn pair(&[t, bits]: &[u64; 2]) -> SampleRef<'_> {
    SampleRef {
        ts: t as i64,
        bits,
        detail: &[],
    }
}
fn split_end<'a, T>(v: &mut &'a [T], pred: impl Fn(&T) -> bool) -> &'a [T] {
    let (h, r) = v.split_at(v.partition_point(pred));
    *v = r;
    h
}

#[derive(Clone, Copy)]
pub(super) enum Samples<'a> {
    Plain(&'a [[u64; 2]]),
    Detailed(&'a [Point]),
}
impl<'a> Samples<'a> {
    pub fn new(row: &'a Selected) -> Self {
        match row {
            Selected::Plain(v) => Self::Plain(v),
            Selected::Detailed(v) => Self::Detailed(v),
        }
    }
    pub fn take_before(&mut self, end: i64) -> Self {
        match self {
            Self::Plain(v) => Self::Plain(split_end(v, |p| (p[0] as i64) < end)),
            Self::Detailed(v) => Self::Detailed(split_end(v, |p| p.ts < end)),
        }
    }
    pub fn first(self) -> Option<SampleRef<'a>> {
        match self {
            Self::Plain(v) => v.first().map(pair),
            Self::Detailed(v) => v.first().map(Point::as_ref),
        }
    }
    pub fn last(self) -> Option<SampleRef<'a>> {
        match self {
            Self::Plain(v) => v.last().map(pair),
            Self::Detailed(v) => v.last().map(Point::as_ref),
        }
    }
}

pub(super) const FIRST_FIELD: i64 = 32;
pub(super) const LAST_FIELD: i64 = FIRST_FIELD + 11;

impl Summary {
    pub(super) fn same_window(&self, o: &Self, k: MetricKind) -> Result<bool> {
        let h = match (&self.hist, &o.hist) {
            (None, None) => true,
            (Some(a), Some(b)) => a.point(LAST_FIELD)? == b.point(LAST_FIELD)?,
            _ => false,
        };
        Ok(self.words(k) == o.words(k) && h)
    }
    pub(super) fn columns(&self, k: MetricKind) -> Result<smallvec::SmallVec<[Point; 12]>> {
        let pt = |(i, bits)| {
            let (ts, detail) = (FIRST_FIELD + i as i64, Box::default());
            Point { ts, bits, detail }
        };
        let mut row: smallvec::SmallVec<[Point; 12]> =
            self.words(k).into_iter().enumerate().map(pt).collect();
        if let Some(h) = &self.hist {
            row.push(h.point(LAST_FIELD)?);
        }
        Ok(row)
    }
    pub(super) fn from_columns(row: &[Point]) -> Result<(Self, MetricKind)> {
        let ok = (11..=12).contains(&row.len())
            && row
                .iter()
                .zip(FIRST_FIELD..)
                .all(|(p, t)| p.ts == t && (t == LAST_FIELD || p.detail.is_empty()));
        ensure!(ok, "incomplete tier");
        let kind = MetricKind::from_wire(i32::try_from(row[0].bits)?);
        ensure!(kind as u64 == row[0].bits, "unknown tier metric kind");
        let dec = |h: &Point| {
            Distribution::decode(h.as_ref().histogram().context("missing bucket")?).map(Box::new)
        };
        let hist = row.get(11).map(dec).transpose()?;
        let match_k = hist.is_some() == (kind == MetricKind::Histogram);
        ensure!(match_k, "tier kind and payload differ");
        Ok((Self::decode_words(row, hist), kind))
    }
    pub fn reduce<'a>(
        k: MetricKind,
        pts: Samples<'a>,
        prev: Option<SampleRef<'a>>,
        lo: i64,
        d: bool,
    ) -> Result<Option<Self>> {
        match pts {
            Samples::Plain(v) => {
                if k == MetricKind::Counter
                    && !d
                    && let Some(s) = Self::monotone(v, prev)
                {
                    return Ok(Some(s));
                }
                Self::accumulate(k, v.iter().map(pair), prev, lo, d)
            }
            Samples::Detailed(v) => Self::accumulate(k, v.iter().map(Point::as_ref), prev, lo, d),
        }
    }
    fn monotone(v: &[[u64; 2]], prev: Option<SampleRef<'_>>) -> Option<Self> {
        let ([ft, fb], [lt, lb]) = (*v.first()?, *v.last()?);
        let base = prev.map_or(fb, |p| p.bits);
        let bad = v.len() < 16 || prev.is_some_and(|p| p.bits == STALE_BITS);
        let oor = lb >= f64::INFINITY.to_bits() || base > fb || base >> 52 != lb >> 52;
        if bad || oor || !crate::kernel::value_bits_ordered(v) {
            return None;
        }
        let (first, last) = (f64::from_bits(fb), f64::from_bits(lb));
        let sum = v.iter().fold(0., |s, p| s + f64::from_bits(p[1]));
        let mut s = Self::default();
        (s.n, s.min, s.max, s.sum) = (v.len() as u64, first, last, sum);
        (s.first, s.first_time, s.last, s.last_time) = (first, ft as i64, last, lt as i64);
        s.increase = last - f64::from_bits(base);
        Some(s)
    }
    fn accumulate<'a>(
        kind: MetricKind,
        pts: impl Iterator<Item = SampleRef<'a>>,
        previous: Option<SampleRef<'a>>,
        start: i64,
        delta: bool,
    ) -> Result<Option<Self>> {
        let (mut r, mut lh) = (Self::default(), None);
        let mut prev = previous.filter(|p| p.bits != STALE_BITS);
        let mut after_stale = previous.is_some_and(|p| p.bits == STALE_BITS);
        for p in pts {
            if p.bits == STALE_BITS {
                (prev, lh, after_stale) = (None, None, true);
                continue;
            }
            let v = f64::from_bits(p.bits);
            if r.n == 0 {
                (r.min, r.max, r.first, r.first_time) = (v, v, v, p.ts);
            }
            (r.min, r.max, r.sum, r.n) = (r.min.min(v), r.max.max(v), r.sum + v, r.n + 1);
            (r.last, r.last_time) = (v, p.ts);
            let ps = p.start_ns();
            let fresh =
                delta || after_stale || (ps != 0 && ps as i128 >= start as i128 * 1_000_000);
            let rst = |o: SampleRef<'_>| ps != 0 && o.start_ns() != 0 && o.start_ns() != ps;
            if let Some(data) = p.histogram() {
                ensure!(r.n == 1 || r.hist.is_some(), "mixed histograms and floats");
                let cur = Distribution::decode(data)?;
                if cur.hint == 3 || kind == MetricKind::GaugeHistogram {
                    (r.hist, lh) = (Some(Box::new(cur)), None);
                } else {
                    let mut ch = cur.clone();
                    if let Some(old) = prev {
                        if lh.is_none() {
                            lh = old.histogram().map(Distribution::decode).transpose()?;
                        }
                        if let Some(pr) = &lh {
                            if cur.has_reset(pr) || rst(old) {
                                r.resets += 1;
                            } else {
                                ch.combine(pr, -1.)?;
                            }
                        }
                    } else if !fresh && cur.hint != 1 {
                        ch.clear();
                    }
                    match &mut r.hist {
                        Some(t) => t.combine(&ch, 1.)?,
                        None => r.hist = Some(Box::new(ch)),
                    }
                    lh = Some(cur);
                }
            } else {
                ensure!(r.hist.is_none(), "mixed histograms and floats");
                if kind == MetricKind::Counter {
                    match prev {
                        Some(old) if rst(old) || v < f64::from_bits(old.bits) => {
                            (r.increase, r.resets) = (r.increase + v, r.resets + 1)
                        }
                        Some(old) => r.increase += v - f64::from_bits(old.bits),
                        None if fresh => r.increase += v,
                        None => {}
                    }
                }
            }
            (prev, after_stale) = (Some(p), false);
        }
        Ok((r.n != 0).then_some(r))
    }
    pub fn merge(&mut self, o: Self, kind: MetricKind) -> Result<()> {
        (self.min, self.max, self.sum) =
            (self.min.min(o.min), self.max.max(o.max), self.sum + o.sum);
        (self.n, self.increase) = (self.n + o.n, self.increase + o.increase);
        self.resets += o.resets;
        if kind == MetricKind::Counter {
            (self.first, self.last) = (self.first + o.first, self.last + o.last);
        } else {
            if o.first_time < self.first_time {
                self.first = o.first;
            }
            if o.last_time > self.last_time {
                self.last = o.last;
            }
        }
        self.first_time = self.first_time.min(o.first_time);
        self.last_time = self.last_time.max(o.last_time);
        match (&mut self.hist, o.hist) {
            (Some(a), Some(b)) => a.combine(&b, 1.),
            (None, None) => Ok(()),
            _ => anyhow::bail!("cannot combine float and histogram distributions"),
        }
    }
    pub fn point(&self, stat: Statistic, ts: i64) -> Result<Point> {
        use Statistic::*;
        let h = self.hist.as_deref();
        let v = match stat {
            Min => self.min,
            Max => self.max,
            Sum => h.map_or(self.sum, |x| x.sum),
            Count => h.map_or(self.n as f64, |x| x.count),
            Last => self.last,
            LastTime => self.last_time as f64 / 1000.,
            First => self.first,
            FirstTime => self.first_time as f64 / 1000.,
            Increase => self.increase,
            Resets => self.resets as f64,
            Histogram => return h.context("histogram required")?.point(ts),
        };
        Ok(SampleRef::float(ts, v).to_owned())
    }
    pub fn kind(&self, kind: MetricKind) -> MetricKind {
        if self.hist.is_some() {
            MetricKind::Histogram
        } else if matches!(kind, MetricKind::Histogram | MetricKind::GaugeHistogram) {
            MetricKind::Counter
        } else {
            kind
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_and_sealed_histograms_vote_on_the_same_window_columns() -> Result<()> {
        use crate::wire::{Count, Histogram, Span};
        use prost::Message;
        let side = |counts: Vec<f64>| {
            Distribution::decode(
                &Histogram {
                    count: Some(Count::Float(counts.iter().sum())),
                    positive_spans: vec![Span {
                        offset: 0,
                        length: 2,
                    }],
                    positive_counts: counts,
                    reset_hint: 2,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        };
        let mut delta = side(vec![4., 6.])?;
        delta.combine(&side(vec![4., 5.])?, -1.)?;
        let raw = Summary {
            n: 1,
            hist: Some(Box::new(delta)),
            ..Default::default()
        };
        let kind = MetricKind::Histogram;
        let (mut sealed, _) = Summary::from_columns(&raw.columns(kind)?)?;
        assert!(raw.same_window(&sealed, kind)?);
        sealed.hist = Some(Box::new(side(vec![1., 0.])?));
        assert!(!raw.same_window(&sealed, kind)?);
        sealed.hist = Some(Box::new(side(vec![0., 1.])?));
        sealed.first = -0.;
        assert!(!raw.same_window(&sealed, kind)?);
        Ok(())
    }

    #[test]
    fn counter_windows_match_ordered_reduction_through_resets_gaps_and_ulp_boundaries() {
        let base = 1.0f64.to_bits();
        let samples: Vec<_> = (0..521u64)
            .map(|i| [1000 + i * 10, base + i * i / 2])
            .collect();
        let check = |pairs: &[[u64; 2]], prior: Option<u64>| {
            let prev = prior.map(|bits| SampleRef {
                ts: 900,
                bits,
                detail: &[],
            });
            let expected = Summary::accumulate(
                MetricKind::Counter,
                pairs.iter().map(pair),
                prev,
                980,
                false,
            )
            .unwrap()
            .unwrap();
            let actual =
                Summary::reduce(MetricKind::Counter, Samples::Plain(pairs), prev, 980, false)
                    .unwrap()
                    .unwrap();
            assert!(actual.same_window(&expected, MetricKind::Counter).unwrap());
            for stat in Statistic::ALL {
                if stat.compatible(MetricKind::Counter) {
                    assert_eq!(
                        actual.point(stat, 9999).unwrap(),
                        expected.point(stat, 9999).unwrap(),
                        "{stat:?}, prior={prior:?}"
                    );
                }
            }
        };
        for prior in [
            None,
            Some(base),
            Some(base - 1),
            Some(base + 9),
            Some(STALE_BITS),
        ] {
            check(&samples, prior);
        }
        for pos in [0, 1, 15, 16, 31, 255, 256, 257, 511, 512, 513, 519, 520] {
            for bits in [
                0,
                base,
                2.0f64.to_bits(),
                (-0.0f64).to_bits(),
                STALE_BITS,
                f64::INFINITY.to_bits(),
                f64::NAN.to_bits(),
            ] {
                let mut modified = samples.clone();
                modified[pos][1] = bits;
                check(&modified, Some(base));
            }
        }
        let tiny: Vec<_> = (0..360u64).map(|i| [i, i / 2]).collect();
        check(&tiny, None);
    }

    #[test]
    fn prop_bug19_monotone_matches_accumulate_same_window() {
        use zm_core::prop::{check, shrink_u64, shrink_vec};
        check(
            "bug19_monotone_same_window",
            128,
            |r| {
                let n = r.range_u64(16, 48) as usize;
                let mut vals = Vec::with_capacity(n);
                let prev = if r.bool() {
                    // Exponent-crossing non-dyadic counter sequence: exercises `base >> 52 != lb >> 52`
                    // where pairwise `sum(v_i - v_{i-1})` can differ from `last - base` by >= 1 ULP.
                    let start = 1.0 + (r.range_u64(0, 15) as f64) * 0.1;
                    let step = (r.range_u64(1, 25) as f64) * 0.1 + 1e-15;
                    let mut v = start;
                    let prev_bits = r.bool().then(|| (start - 0.1).max(0.0).to_bits());
                    for _ in 0..n {
                        v += step;
                        vals.push(v.to_bits());
                    }
                    prev_bits
                } else {
                    let exp = r.range_u64(0x3ff, 0x410) << 52;
                    let mut cur = exp | r.range_u64(1, 1 << 20);
                    let prev_bits = r.bool().then(|| cur.saturating_sub(r.range_u64(0, 100)));
                    for _ in 0..n {
                        cur = cur.saturating_add(r.range_u64(0, 1 << 12));
                        vals.push(cur);
                    }
                    prev_bits
                };
                if r.next_usize(4) == 0 {
                    let idx = r.next_usize(n);
                    vals[idx] =
                        *r.choose(&[0, STALE_BITS, f64::INFINITY.to_bits(), (-0.0f64).to_bits()]);
                }
                (prev, vals)
            },
            |&(prev, ref vals)| {
                let mut out: Vec<_> = shrink_vec(vals, |&x| shrink_u64(x))
                    .into_iter()
                    .filter(|v| !v.is_empty())
                    .map(|v| (prev, v))
                    .collect();
                if prev.is_some() {
                    out.push((None, vals.clone()));
                }
                out
            },
            |&(prev_bits, ref vals)| -> Result<()> {
                let pairs: Vec<[u64; 2]> = vals
                    .iter()
                    .enumerate()
                    .map(|(i, &b)| [1000 + i as u64 * 10, b])
                    .collect();
                let detailed: Vec<Point> = pairs
                    .iter()
                    .map(|&[t, b]| Point {
                        ts: t as i64,
                        bits: b,
                        detail: Box::default(),
                    })
                    .collect();
                let prev = prev_bits.map(|bits| SampleRef {
                    ts: 900,
                    bits,
                    detail: &[],
                });
                let a = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Plain(&pairs),
                    prev,
                    980,
                    false,
                )?;
                let b = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Detailed(&detailed),
                    prev,
                    980,
                    false,
                )?;
                match (a, b) {
                    (None, None) => Ok(()),
                    (Some(a), Some(b)) => {
                        ensure!(
                            a.same_window(&b, MetricKind::Counter)?,
                            "Plain vs Detailed same_window diverged"
                        );
                        for stat in Statistic::ALL {
                            if stat.compatible(MetricKind::Counter) {
                                ensure!(
                                    a.point(stat, 2000)? == b.point(stat, 2000)?,
                                    "stat {stat:?} mismatch"
                                );
                            }
                        }
                        Ok(())
                    }
                    _ => anyhow::bail!("Plain vs Detailed presence mismatch"),
                }
            },
        );
    }

    #[test]
    fn prop_bug20_boundary_stale_marker_sets_after_stale() {
        use crate::wire::{Count, Histogram, Span};
        use prost::Message;
        use zm_core::prop::{check, shrink_vec};
        let hist_pt = |ts: i64, c1: f64, c2: f64| {
            let h = Histogram {
                schema: 1,
                count: Some(Count::Float(c1 + c2)),
                sum: c1 + 2. * c2,
                positive_spans: vec![Span {
                    offset: 0,
                    length: 2,
                }],
                positive_counts: vec![c1, c2],
                reset_hint: 2,
                ..Default::default()
            };
            let mut detail = vec![0; crate::model::DETAIL_HEADER];
            detail[0] = crate::model::HISTOGRAM;
            h.encode(&mut detail).unwrap();
            Point {
                ts,
                bits: (c1 + 2. * c2).to_bits(),
                detail: detail.into(),
            }
        };
        check(
            "bug20_boundary_stale",
            128,
            |r| {
                let len = if r.bool() {
                    r.range_u64(16, 24)
                } else {
                    r.range_u64(1, 5)
                } as usize;
                let base = r.range_u64(1, 100) as f64;
                let mut vs = vec![base];
                for _ in 1..len {
                    vs.push(vs.last().unwrap() + r.range_u64(0, 5) as f64);
                }
                vs
            },
            |vs| {
                shrink_vec(vs, |_| vec![])
                    .into_iter()
                    .filter(|v| !v.is_empty())
                    .collect()
            },
            |vs| -> Result<()> {
                let stale = SampleRef {
                    ts: 90,
                    bits: STALE_BITS,
                    detail: &[],
                };
                let pairs: Vec<[u64; 2]> = vs
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| [100 + i as u64, v.to_bits()])
                    .collect();
                let detailed: Vec<Point> = pairs
                    .iter()
                    .map(|&[t, b]| Point {
                        ts: t as i64,
                        bits: b,
                        detail: Box::default(),
                    })
                    .collect();
                let mut with_in = vec![Point {
                    ts: 100,
                    bits: STALE_BITS,
                    detail: Box::default(),
                }];
                with_in.extend(detailed.iter().enumerate().map(|(i, p)| Point {
                    ts: 101 + i as i64,
                    ..p.clone()
                }));
                let plain = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Plain(&pairs),
                    Some(stale),
                    100,
                    false,
                )?
                .unwrap();
                let det = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Detailed(&detailed),
                    Some(stale),
                    100,
                    false,
                )?
                .unwrap();
                let in_win = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Detailed(&with_in),
                    None,
                    100,
                    false,
                )?
                .unwrap();
                ensure!(
                    plain.same_window(&det, MetricKind::Counter)?,
                    "Plain vs Detailed after boundary stale"
                );
                ensure!(
                    plain.point(Statistic::Increase, 200)?
                        == in_win.point(Statistic::Increase, 200)?,
                    "counter boundary stale dropped first sample"
                );
                ensure!(
                    plain.increase >= vs[0],
                    "counter increase {} < first post-stale {}",
                    plain.increase,
                    vs[0]
                );
                // Histogram with boundary STALE_BITS must retain full post-stale observation.
                let hpts = vec![hist_pt(100, vs[0], 2.0), hist_pt(110, vs[0] + 1.0, 3.0)];
                let hsum = Summary::reduce(
                    MetricKind::Histogram,
                    Samples::Detailed(&hpts),
                    Some(stale),
                    100,
                    false,
                )?
                .unwrap();
                let h = hsum.hist.as_ref().context("missing hist")?;
                ensure!(
                    (h.count - (vs[0] + 4.0)).abs() < 1e-6,
                    "histogram boundary stale cleared count: {}",
                    h.count
                );
                Ok(())
            },
        );
    }
}

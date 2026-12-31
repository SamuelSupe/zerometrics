use super::distribution::Distribution;
use crate::{
    config::Statistic,
    kernel::STALE_BITS,
    model::{MetricKind, Point, SampleRef},
    storage::Selected,
};
use anyhow::{Context, Result, ensure};

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Summary {
    n: u64,
    min: f64,
    max: f64,
    sum: f64,
    first: f64,
    first_time: i64,
    last: f64,
    last_time: i64,
    increase: f64,
    resets: u64,
    hist: Option<Box<Distribution>>,
}

fn reset(prev: SampleRef<'_>, current: SampleRef<'_>) -> bool {
    let a = prev.start_ns();
    let b = current.start_ns();
    (a != 0 && b != 0 && a != b) || f64::from_bits(current.bits) < f64::from_bits(prev.bits)
}

fn pair(&[t, bits]: &[u64; 2]) -> SampleRef<'_> {
    SampleRef {
        ts: t as i64,
        bits,
        detail: &[],
    }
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
            Self::Plain(v) => {
                let (head, rest) = v.split_at(v.partition_point(|p| (p[0] as i64) < end));
                *v = rest;
                Self::Plain(head)
            }
            Self::Detailed(v) => {
                let (head, rest) = v.split_at(v.partition_point(|p| p.ts < end));
                *v = rest;
                Self::Detailed(head)
            }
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

// Private statistic ordinals, outside the public 0..11 range. These are
// lossless columns in a replicated tier file, never ordinary query samples.
pub(super) const FIRST_FIELD: i64 = 32;
pub(super) const LAST_FIELD: i64 = FIRST_FIELD + 11;
impl Summary {
    fn words(&self, kind: MetricKind) -> [u64; 11] {
        [
            kind as u64,
            self.n,
            self.min.to_bits(),
            self.max.to_bits(),
            self.sum.to_bits(),
            self.first.to_bits(),
            self.first_time as u64,
            self.last.to_bits(),
            self.last_time as u64,
            self.increase.to_bits(),
            self.resets,
        ]
    }

    pub(super) fn same_window(&self, other: &Self, kind: MetricKind) -> Result<bool> {
        if self.words(kind) != other.words(kind) {
            return Ok(false);
        }
        // A live distribution has a source reset hint and may still have
        // zero buckets. A sealed window is encoded as a gauge histogram.
        // Compare the same lossless window columns at both boundaries.
        Ok(match (&self.hist, &other.hist) {
            (None, None) => true,
            (Some(a), Some(b)) => a.point(LAST_FIELD)? == b.point(LAST_FIELD)?,
            _ => false,
        })
    }

    pub(super) fn columns(&self, kind: MetricKind) -> Result<smallvec::SmallVec<[Point; 12]>> {
        let mut row: smallvec::SmallVec<[Point; 12]> = self
            .words(kind)
            .into_iter()
            .enumerate()
            .map(|(i, bits)| Point {
                ts: FIRST_FIELD + i as i64,
                bits,
                detail: Box::default(),
            })
            .collect();
        if let Some(h) = &self.hist {
            row.push(h.point(LAST_FIELD)?);
        }
        Ok(row)
    }
    pub(super) fn from_columns(row: &[Point]) -> Result<(Self, MetricKind)> {
        ensure!(
            (11..=12).contains(&row.len())
                && row.iter().enumerate().all(
                    |(i, p)| p.ts == FIRST_FIELD + i as i64 && (i == 11 || p.detail.is_empty())
                ),
            "incomplete tier state"
        );
        let kind = MetricKind::from_wire(i32::try_from(row[0].bits)?);
        ensure!(kind as u64 == row[0].bits, "unknown tier metric kind");
        let hist = if let Some(h) = row.get(11) {
            Some(Box::new(Distribution::decode(
                h.as_ref().histogram().context("missing bucket state")?,
            )?))
        } else {
            None
        };
        ensure!(
            hist.is_some() == (kind == MetricKind::Histogram),
            "tier kind and payload differ"
        );
        let f = |i: usize| f64::from_bits(row[i].bits);
        Ok((
            Self {
                n: row[1].bits,
                min: f(2),
                max: f(3),
                sum: f(4),
                first: f(5),
                first_time: row[6].bits as i64,
                last: f(7),
                last_time: row[8].bits as i64,
                increase: f(9),
                resets: row[10].bits,
                hist,
            },
            kind,
        ))
    }

    pub fn reduce<'a>(
        kind: MetricKind,
        points: Samples<'a>,
        previous: Option<SampleRef<'a>>,
        start: i64,
        delta: bool,
        stats: &[Statistic],
    ) -> Result<Option<Self>> {
        match points {
            Samples::Plain(v) => {
                if kind == MetricKind::Counter
                    && !delta
                    && let Some(summary) = Self::monotone(v, previous, stats)
                {
                    return Ok(Some(summary));
                }
                Self::accumulate(kind, v.iter().map(pair), previous, start, delta)
            }
            Samples::Detailed(v) => {
                Self::accumulate(kind, v.iter().map(Point::as_ref), previous, start, delta)
            }
        }
    }

    fn monotone(
        v: &[[u64; 2]],
        previous: Option<SampleRef<'_>>,
        stats: &[Statistic],
    ) -> Option<Self> {
        if v.len() < 16 {
            return None;
        }
        let [first_ts, first] = v[0];
        let [last_ts, last] = *v.last()?;
        let base = previous
            .filter(|p| p.bits != STALE_BITS)
            .map_or(first, |p| p.bits);
        // One finite nonnegative exponent band is an integer grid. All
        // nonnegative partial increases fit its 52-bit fraction, so endpoint
        // subtraction is bit-exact even when the original values are fractional.
        if last >= f64::INFINITY.to_bits()
            || base > first
            || base >> 52 != last >> 52
            || !crate::kernel::value_bits_ordered(v)
        {
            return None;
        }
        let (first, last) = (f64::from_bits(first), f64::from_bits(last));
        Some(Self {
            n: v.len() as u64,
            min: first,
            max: last,
            // The default counter statistics are fully determined by the
            // verified endpoints. An explicit sum still needs ordered addition.
            sum: if stats.contains(&Statistic::Sum) {
                v.iter().fold(0., |sum, p| sum + f64::from_bits(p[1]))
            } else {
                0.
            },
            first,
            last,
            first_time: first_ts as i64,
            last_time: last_ts as i64,
            increase: last - f64::from_bits(base),
            ..Self::default()
        })
    }

    fn accumulate<'a>(
        kind: MetricKind,
        points: impl Iterator<Item = SampleRef<'a>>,
        previous: Option<SampleRef<'a>>,
        start: i64,
        delta: bool,
    ) -> Result<Option<Self>> {
        let mut result = Self::default();
        let mut prev = previous.filter(|p| p.bits != STALE_BITS);
        let mut last_hist = None;
        let mut after_stale = false;
        for p in points {
            if p.bits == STALE_BITS {
                prev = None;
                last_hist = None;
                after_stale = true;
                continue;
            }
            let v = f64::from_bits(p.bits);
            if result.n == 0 {
                result.min = v;
                result.max = v;
                result.first = v;
                result.first_time = p.ts;
            }
            result.min = result.min.min(v);
            result.max = result.max.max(v);
            result.sum += v;
            result.n += 1;
            result.last = v;
            result.last_time = p.ts;
            let sample = p;
            let known_start =
                sample.start_ns() != 0 && sample.start_ns() as i128 >= start as i128 * 1_000_000;
            if let Some(data) = sample.histogram() {
                ensure!(
                    result.n == 1 || result.hist.is_some(),
                    "mixed histograms and floats in a rollup window"
                );
                let current = Distribution::decode(data)?;
                if current.hint == 3 || kind == MetricKind::GaugeHistogram {
                    result.hist = Some(Box::new(current));
                    last_hist = None;
                } else {
                    let mut change = current.clone();
                    if let Some(old) = prev {
                        if last_hist.is_none() {
                            last_hist = old.histogram().map(Distribution::decode).transpose()?;
                        }
                        if let Some(prior) = &last_hist {
                            let old_start = old.start_ns();
                            if current.has_reset(prior)
                                || (old_start != 0
                                    && sample.start_ns() != 0
                                    && sample.start_ns() != old_start)
                            {
                                result.resets += 1;
                            } else {
                                change.combine(prior, -1.)?;
                            }
                        }
                    } else if !delta && !known_start && !after_stale && current.hint != 1 {
                        // The first observation is a baseline if its start time is unknown.
                        change.clear();
                    }
                    if let Some(total) = &mut result.hist {
                        total.combine(&change, 1.)?;
                    } else {
                        result.hist = Some(Box::new(change));
                    }
                    last_hist = Some(current);
                }
            } else {
                ensure!(
                    result.hist.is_none(),
                    "mixed histograms and floats in a rollup window"
                );
                if kind == MetricKind::Counter {
                    if let Some(old) = prev {
                        if reset(old, p) {
                            result.increase += v;
                            result.resets += 1;
                        } else {
                            result.increase += v - f64::from_bits(old.bits);
                        }
                    } else if delta || known_start || after_stale {
                        result.increase += v;
                    }
                }
            }
            prev = Some(p);
            after_stale = false;
        }
        Ok((result.n != 0).then_some(result))
    }

    /// Counter differences are already reset-adjusted per original stream.
    /// Only then can instances that share the projected labels be combined.
    pub fn merge(&mut self, other: Self, kind: MetricKind) -> Result<()> {
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.sum += other.sum;
        self.n += other.n;
        self.increase += other.increase;
        self.resets += other.resets;
        if kind == MetricKind::Counter {
            self.first += other.first;
            self.last += other.last;
        } else {
            if other.first_time < self.first_time {
                self.first = other.first;
            }
            if other.last_time > self.last_time {
                self.last = other.last;
            }
        }
        self.first_time = self.first_time.min(other.first_time);
        self.last_time = self.last_time.max(other.last_time);
        match (&mut self.hist, other.hist) {
            (Some(a), Some(b)) => a.combine(&b, 1.)?,
            (None, None) => {}
            _ => anyhow::bail!("cannot combine float and histogram distributions"),
        }
        Ok(())
    }
    pub fn point(&self, stat: Statistic, ts: i64) -> Result<Point> {
        use Statistic::*;
        let value = match stat {
            Min => self.min,
            Max => self.max,
            Sum => self.hist.as_ref().map_or(self.sum, |h| h.sum),
            Count => self.hist.as_ref().map_or(self.n as f64, |h| h.count),
            Last => self.last,
            LastTime => self.last_time as f64 / 1000.,
            First => self.first,
            FirstTime => self.first_time as f64 / 1000.,
            Increase => self.increase,
            Resets => self.resets as f64,
            Histogram => {
                return self
                    .hist
                    .as_ref()
                    .context("histogram statistic requires histogram samples")?
                    .point(ts);
            }
        };
        Ok(SampleRef::float(ts, value).to_owned())
    }
    pub fn kind(&self, kind: MetricKind) -> MetricKind {
        if self.hist.is_some() {
            MetricKind::Histogram
        } else if matches!(kind, MetricKind::Histogram | MetricKind::GaugeHistogram) {
            // Classic histogram buckets are ordinary cumulative float series.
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
            for stats in [Statistic::defaults(MetricKind::Counter), &Statistic::ALL] {
                let actual = Summary::reduce(
                    MetricKind::Counter,
                    Samples::Plain(pairs),
                    prev,
                    980,
                    false,
                    stats,
                )
                .unwrap()
                .unwrap();
                for &stat in stats {
                    if stat.compatible(MetricKind::Counter) {
                        let a = actual.point(stat, 9999).unwrap();
                        let b = expected.point(stat, 9999).unwrap();
                        assert_eq!(a, b, "{stat:?}, prior={prior:?}");
                    }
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
}

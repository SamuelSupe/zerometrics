//! Reuse a time grid across series with the same regular sampling interval.
//! The first point in every window is strictly after the lower endpoint.
mod stats;
use super::{Aggregate, Group, Plan, Slot, SlotExt, add};
use crate::kernel::packed::Stat;
use crate::storage::floats::Span;
use anyhow::{Result, ensure};
use serde::Deserialize;
use stats::{QuantileScratch, SlidingStats, linreg_float, var_float};

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Function {
    Selector,
    Rate,
    Increase,
    Delta,
    Resets,
    Changes,
    CountOverTime,
    PresentOverTime,
    LastOverTime,
    MaxOverTime,
    MinOverTime,
    SumOverTime,
    AvgOverTime,
    Deriv,
    PredictLinear,
    StddevOverTime,
    StdvarOverTime,
    QuantileOverTime,
}

#[derive(Default, Clone, Copy)]
struct Bounds {
    lo: usize,
    hi: usize,
    sampled: f64,
    left: f64,
    right: f64,
    factor: f64,
}

pub(super) struct Windows {
    function: Function,
    op: Aggregate,
    start: i64,
    step: i64,
    window: i64,
    seconds: f64,
    param: Option<f64>,
    grid: Option<(i64, i64, usize)>,
    bounds: Vec<Bounds>,
    input: Vec<u64>,
    pts: Vec<zm_core::kernel::promql::Point24>,
    events: Vec<usize>,
    dense: bool,
    bin_width: Option<usize>,
    bins: Vec<f64>,
    row: Vec<f64>,
    extrema: Vec<(usize, f64)>,
    quantile: QuantileScratch,
}

impl Windows {
    pub fn new(p: &Plan) -> Result<Self> {
        let steps = if p.step == 0 {
            1
        } else {
            (p.end - p.start) / p.step + 1
        };
        ensure!((1..=11001).contains(&steps), "invalid batch range");
        ensure!(
            p.start
                .checked_sub(p.window)
                .and_then(|v| v.checked_add(1))
                .is_some(),
            "invalid window bounds"
        );
        match p.function {
            Function::QuantileOverTime => {
                ensure!(
                    p.param
                        .is_some_and(|q| q.is_finite() && (0.0..=1.0).contains(&q)),
                    crate::storage::floats::Unsupported
                );
            }
            Function::PredictLinear => {
                ensure!(
                    p.param.is_some_and(f64::is_finite),
                    crate::storage::floats::Unsupported
                );
            }
            _ => {}
        }
        // Go time.Duration.Seconds splits out the integer seconds first.
        let seconds = (p.window / 1000) as f64 + ((p.window % 1000) * 1_000_000) as f64 / 1e9;
        Ok(Self {
            function: p.function,
            op: p.aggregate,
            start: p.start,
            step: p.step,
            window: p.window,
            seconds,
            param: p.param,
            grid: None,
            bounds: vec![Bounds::default(); steps as usize],
            input: vec![],
            pts: vec![],
            events: vec![],
            dense: false,
            bin_width: None,
            bins: vec![],
            row: vec![],
            extrema: vec![],
            quantile: QuantileScratch::default(),
        })
    }
    pub fn steps(&self) -> usize {
        self.bounds.len()
    }
    pub fn is_heavy(&self) -> bool {
        matches!(
            self.function,
            Function::Deriv
                | Function::PredictLinear
                | Function::StddevOverTime
                | Function::StdvarOverTime
                | Function::QuantileOverTime
        )
    }

    fn prepare(&mut self, s: &Span) {
        let n = s.len();
        if n == 0 {
            self.grid = None;
            self.dense = false;
            self.bin_width = None;
            for b in &mut self.bounds {
                b.lo = 0;
                b.hi = 0;
            }
            return;
        }
        let grid = (s.time(0), s.stride(), n);
        if self.grid == Some(grid) {
            return;
        }
        self.grid = (grid.1 > 0).then_some(grid);
        let minimum = if matches!(
            self.function,
            Function::Rate
                | Function::Increase
                | Function::Delta
                | Function::Deriv
                | Function::PredictLinear
        ) {
            2
        } else {
            1
        };
        self.dense = true;
        let (mut lo, mut hi) = (0, 0);
        for (i, b) in self.bounds.iter_mut().enumerate() {
            let t = self.start + i as i64 * self.step;
            let start = t.saturating_sub(self.window);
            while lo < n && s.time(lo) <= start {
                lo += 1;
            }
            hi = hi.max(lo);
            while hi < n && s.time(hi) <= t {
                hi += 1;
            }
            b.lo = lo;
            b.hi = hi;
            self.dense &= hi - lo >= minimum;
            if hi - lo >= 2
                && matches!(
                    self.function,
                    Function::Rate | Function::Delta | Function::Increase
                )
            {
                let first = s.time(lo);
                let last = s.time(hi - 1);
                b.sampled = (last - first) as f64 / 1000.;
                let average = b.sampled / (hi - lo - 1) as f64;
                let adjust = |ms: i64| {
                    let d = ms as f64 / 1000.;
                    if d >= average * 1.1 { average / 2. } else { d }
                };
                b.left = adjust(first - start);
                b.right = adjust(t - last);
                b.factor = (b.sampled + b.left + b.right) / b.sampled;
                if self.function == Function::Rate {
                    b.factor /= self.seconds
                }
            }
        }
        self.bin_width = self.regular_bins();
    }

    /// Every window must cover an integral number of the same disjoint
    /// bins. Checking both boundaries excludes partial or changing windows.
    fn regular_bins(&self) -> Option<usize> {
        if !self.dense
            || self.bounds.len() < 8
            || self.grid.is_none()
            || !matches!(
                self.function,
                Function::MinOverTime
                    | Function::MaxOverTime
                    | Function::SumOverTime
                    | Function::AvgOverTime
            )
        {
            return None;
        }
        let first = self.bounds[0];
        let width = self.bounds[1].lo - first.lo;
        if !(8..=256).contains(&width) || !(first.hi - first.lo).is_multiple_of(width) {
            return None;
        }
        self.bounds
            .windows(2)
            .all(|w| w[0].lo + width == w[1].lo && w[0].hi + width == w[1].hi)
            .then_some(width)
    }

    pub fn evaluate(
        &mut self,
        s: &Span,
        group: &mut Group,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        use Function::*;
        self.prepare(s);
        if !self.dense && group.counts.is_empty() {
            group.counts.resize(group.slots.len(), group.uniform);
        }
        let accumulate = group.counts.is_empty()
            && group.uniform > 0
            && matches!(self.op, Aggregate::Sum | Aggregate::Avg)
            && group.slots.len() >= 64;
        if group.counts.is_empty() {
            group.uniform += 1;
        }
        if accumulate {
            self.row.clear();
            self.row.reserve(group.slots.len());
        }
        self.events.clear();
        let op = self.function;
        let exact_sum = matches!(
            op,
            SumOverTime | AvgOverTime | StddevOverTime | StdvarOverTime | Deriv | PredictLinear
        ) && s.exact_sum(&mut self.input);
        let reg_stride = if matches!(op, Deriv | PredictLinear) && exact_sum {
            if s.stride() > 0 {
                s.stride()
            } else {
                let lo0 = self.bounds.first().map_or(0, |b| b.lo);
                let hi_end = self.bounds.last().map_or(0, |b| b.hi);
                if hi_end.saturating_sub(lo0) >= 2 {
                    let d = s.time(lo0 + 1).wrapping_sub(s.time(lo0));
                    if d > 0
                        && (lo0 + 2..hi_end).all(|k| s.time(k).wrapping_sub(s.time(k - 1)) == d)
                    {
                        d
                    } else {
                        0
                    }
                } else {
                    0
                }
            }
        } else {
            0
        };
        let fast_reg_linreg = matches!(op, Deriv | PredictLinear) && exact_sum && reg_stride > 0;
        let origin_ts = if s.is_empty() { 0 } else { s.time(0) };
        let span_dt = if s.len() >= 2 {
            (s.time(s.len() - 1) as i128 - origin_ts as i128).abs()
        } else {
            0
        };
        let fast_int_linreg = !fast_reg_linreg
            && matches!(op, Deriv | PredictLinear)
            && exact_sum
            && s.len() <= 10_000_000
            && span_dt <= 100_000_000_000;
        let fast_int_var = matches!(op, StddevOverTime | StdvarOverTime) && exact_sum;
        let endpoints = matches!(op, Selector | LastOverTime | Delta)
            || s.ascending() && matches!(op, Rate | Increase | Resets | MaxOverTime | MinOverTime);
        let mut bin_width = None;
        let mut reducer = None;
        if !endpoints
            && ((exact_sum && matches!(op, SumOverTime | AvgOverTime))
                || matches!(op, MinOverTime | MaxOverTime))
            && let Some((c, offset)) = s.packed()
        {
            if let Some(width) = self.bin_width
                && let Some(last) = self.bounds.last()
            {
                let stat = match op {
                    MinOverTime => Stat::Min,
                    MaxOverTime => Stat::Max,
                    _ => Stat::Sum,
                };
                let range = offset + self.bounds[0].lo..offset + last.hi;
                c.bins(range, width, stat, &mut self.bins);
                bin_width = Some(width);
            } else {
                let min = if exact_sum {
                    [160, 128, 64, 64][c.width - 1]
                } else if c.width == 1 {
                    64
                } else {
                    32
                };
                if s.len() >= self.bounds.len().saturating_mul(min) {
                    reducer = Some(move |r: std::ops::Range<usize>| {
                        c.reduce(offset + r.start..offset + r.end)
                    });
                }
            }
        }
        let bits = if endpoints
            || bin_width.is_some()
            || reducer.is_some()
            || matches!(op, CountOverTime | PresentOverTime)
        {
            &[][..]
        } else {
            s.bits(&mut self.input)
        };
        let val = |i: usize| f64::from_bits(if endpoints { s.word(i) } else { bits[i] });
        if op == Changes || (!s.ascending() && matches!(op, Rate | Increase | Resets)) {
            crate::kernel::steps::events(bits, op == Changes, &mut self.events);
        }
        let pts_base =
            if matches!(op, Deriv | PredictLinear) && !fast_reg_linreg && !fast_int_linreg {
                self.pts.clear();
                let lo0 = self.bounds.first().map_or(0, |b| b.lo);
                let hi_end = self.bounds.last().map_or(0, |b| b.hi);
                self.pts.reserve(hi_end.saturating_sub(lo0));
                for (k, &word) in bits
                    .iter()
                    .enumerate()
                    .take(hi_end.min(bits.len()))
                    .skip(lo0)
                {
                    self.pts.push(zm_core::kernel::promql::Point24 {
                        ts: s.time(k),
                        val: f64::from_bits(word),
                        st: 0,
                    });
                }
                lo0
            } else {
                0
            };
        let (mut first, mut end) = (0, 0);
        self.extrema.clear();
        let (mut front, mut next, mut cut) = (0, 0, 0);
        let (mut prev_lo, mut prev_hi, mut running) = (0, 0, 0.);
        let mut sliding = SlidingStats::default();
        let reg_stride_dt = (reg_stride as f64) / 1000.0;
        let mut sorted_valid = false;
        let multi_step = self.bounds.len() >= 2;
        for (i, (slot, b)) in group.slots.iter_mut().zip(&self.bounds).enumerate() {
            if i > 0 && i % 256 == 0 {
                check()?;
            }
            let (lo, hi) = (b.lo, b.hi);
            if hi == lo {
                continue;
            }
            if !self.events.is_empty() {
                while first < self.events.len() && self.events[first] < lo {
                    first += 1;
                }
                end = end.max(first);
                while end < self.events.len() && self.events[end] < hi - 1 {
                    end += 1;
                }
            }
            let f = match op {
                CountOverTime => (hi - lo) as f64,
                PresentOverTime => 1.,
                Resets | Changes => (end - first) as f64,
                Selector | LastOverTime => val(hi - 1),
                MaxOverTime if s.ascending() => val(hi - 1),
                MinOverTime if s.ascending() => val(lo),
                MinOverTime | MaxOverTime => {
                    // Keep equal values in arrival order, including signed zero.
                    let maximum = op == MaxOverTime;
                    while front < self.extrema.len() && self.extrema[front].0 < lo {
                        front += 1;
                    }
                    if front == self.extrema.len() {
                        self.extrema.clear();
                        front = 0;
                    }
                    // Split at future left boundaries. Each whole piece can
                    // enter and leave the monotone queue as a single value.
                    next = next.max(lo);
                    while next < hi {
                        let stop = if let Some(width) = bin_width {
                            next + width
                        } else {
                            while cut < self.bounds.len() && self.bounds[cut].lo <= next {
                                cut += 1;
                            }
                            self.bounds.get(cut).map_or(hi, |b| b.lo.min(hi))
                        };
                        let candidate = if let Some(width) = bin_width {
                            self.bins[(next - self.bounds[0].lo) / width]
                        } else if let Some(reduce) = &reducer {
                            let r = reduce(next..stop);
                            if maximum { r.max } else { r.min }
                        } else if !s.vector_extrema() {
                            bits[next..stop].iter().skip(1).fold(val(next), |best, &v| {
                                let x = f64::from_bits(v);
                                if (maximum && x > best) || (!maximum && x < best) {
                                    x
                                } else {
                                    best
                                }
                            })
                        } else if maximum {
                            crate::kernel::extreme::<true>(&bits[next..stop])
                        } else {
                            crate::kernel::extreme::<false>(&bits[next..stop])
                        };
                        while self.extrema.len() > front {
                            let tail = self.extrema[self.extrema.len() - 1].1;
                            if (maximum && tail >= candidate) || (!maximum && tail <= candidate) {
                                break;
                            }
                            self.extrema.pop();
                        }
                        self.extrema.push((next, candidate));
                        next = stop;
                    }
                    self.extrema[front].1
                }
                SumOverTime | AvgOverTime if exact_sum => {
                    let sum = |r: std::ops::Range<usize>| match &reducer {
                        Some(reduce) => reduce(r).sum,
                        None => crate::kernel::sum_exact(&bits[r]),
                    };
                    if let Some(width) = bin_width {
                        let n = (hi - lo) / width;
                        if i == 0 {
                            running = self.bins[..n].iter().sum();
                        } else {
                            running -= self.bins[i - 1];
                            running += self.bins[i + n - 1];
                        }
                    } else {
                        if lo >= prev_hi {
                            running = 0.;
                        } else {
                            running -= sum(prev_lo..lo);
                        }
                        running += sum(prev_hi.max(lo)..hi);
                        (prev_lo, prev_hi) = (lo, hi);
                    }
                    if op == AvgOverTime {
                        running / (hi - lo) as f64
                    } else {
                        running
                    }
                }
                SumOverTime | AvgOverTime => {
                    let avg = op == AvgOverTime;
                    let (mut sum, mut c) = (if avg { val(lo) } else { 0. }, 0.);
                    for &word in &bits[lo + usize::from(avg)..hi] {
                        add(&mut sum, &mut c, f64::from_bits(word));
                    }
                    if avg {
                        let n = (hi - lo) as f64;
                        sum / n + c / n
                    } else {
                        sum + c
                    }
                }
                Rate | Increase | Delta => {
                    if hi - lo < 2 {
                        continue;
                    }
                    let start = val(lo);
                    let mut change = val(hi - 1) - start;
                    // Upstream adds each reset's previous value in time order.
                    // Prefix sum subtraction would change rounding.
                    for &reset in &self.events[first..end] {
                        change += val(reset);
                    }
                    let mut factor = b.factor;
                    if op != Delta && change > 0. && start >= 0. {
                        let zero = b.sampled * (start / change);
                        if zero < b.left {
                            factor = (b.sampled + zero + b.right) / b.sampled;
                            if op == Rate {
                                factor /= self.seconds
                            }
                        }
                    }
                    change * factor
                }
                Deriv | PredictLinear if fast_reg_linreg => {
                    if hi - lo < 2 {
                        continue;
                    }
                    let predict_t = if op == PredictLinear {
                        let t_secs = self.param.ok_or(crate::storage::floats::Unsupported)?;
                        Some((t_secs, self.start + i as i64 * self.step, s.time(lo)))
                    } else {
                        None
                    };
                    sliding.linreg_regular(bits, lo, hi, reg_stride_dt, predict_t)?
                }
                Deriv | PredictLinear if fast_int_linreg => {
                    if hi - lo < 2 {
                        continue;
                    }
                    let predict_t = if op == PredictLinear {
                        let t_secs = self.param.ok_or(crate::storage::floats::Unsupported)?;
                        Some((t_secs, self.start + i as i64 * self.step))
                    } else {
                        None
                    };
                    sliding.linreg_int(s, bits, lo, hi, origin_ts, predict_t)?
                }
                Deriv | PredictLinear => {
                    if hi - lo < 2 {
                        continue;
                    }
                    let predict_t = if op == PredictLinear {
                        let t_secs = self.param.ok_or(crate::storage::floats::Unsupported)?;
                        Some((t_secs, self.start + i as i64 * self.step))
                    } else {
                        None
                    };
                    linreg_float(&self.pts[lo - pts_base..hi - pts_base], predict_t)
                }
                StddevOverTime | StdvarOverTime if fast_int_var => {
                    sliding.var_int(bits, lo, hi, op == StddevOverTime)
                }
                StddevOverTime | StdvarOverTime => var_float(bits, lo, hi, op == StddevOverTime)?,
                QuantileOverTime => {
                    let q = self.param.ok_or(crate::storage::floats::Unsupported)?;
                    let next_disjoint = self.bounds.get(i + 1).is_none_or(|nb| nb.lo >= hi);
                    self.quantile.eval(
                        bits,
                        lo,
                        hi,
                        q,
                        multi_step,
                        next_disjoint,
                        &mut prev_lo,
                        &mut prev_hi,
                        &mut sorted_valid,
                    )
                }
            };
            ensure!(f.is_finite(), crate::storage::floats::Unsupported);
            if accumulate {
                self.row.push(f);
            } else {
                let n = if group.counts.is_empty() {
                    group.uniform
                } else {
                    group.counts[i] += 1;
                    group.counts[i]
                };
                slot.push(self.op, f, n);
            }
        }
        if accumulate {
            crate::kernel::steps::accumulate(&mut group.slots, &self.row);
        }
        Ok(())
    }

    /// Evaluate all time steps for a single series into `out` (using `f64::NAN` for empty steps),
    /// enabling deterministic parallel per-series evaluation before ordered group folding.
    pub fn evaluate_row(
        &mut self,
        s: &Span,
        out: &mut Vec<f64>,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let steps = self.bounds.len();
        let mut single = Group {
            key: Vec::new(),
            slots: vec![Slot::default(); steps],
            uniform: 0,
            counts: Vec::new(),
        };
        self.evaluate(s, &mut single, check)?;
        out.clear();
        out.reserve(steps);
        for (i, slot) in single.slots.into_iter().enumerate() {
            let n = single.counts.get(i).copied().unwrap_or(single.uniform);
            out.push(if n > 0 { slot.value } else { f64::NAN });
        }
        Ok(())
    }
}

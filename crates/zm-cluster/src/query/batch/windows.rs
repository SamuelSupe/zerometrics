//! Reuse a time grid across series with the same regular sampling interval.
use super::{Aggregate, Group, Plan, SlotExt, add};
use crate::kernel::{extreme, packed::Stat, steps, sum_exact};
use crate::storage::floats::{Span, Unsupported};
use anyhow::{Result, ensure};
use serde::Deserialize;
use zm_core::kernel::promql::{Point24, welford_var4};
use zm_promql::aggregators::{WelfordAcc, calc_quantile};
use zm_promql::functions::linear_regression_points;
use zm_promql::{WindowMorselReq, WindowOp as W};

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Function {
    Selector,
    Timestamp,
    Rate,
    Increase,
    Delta,
    Irate,
    Idelta,
    Resets,
    Changes,
    CountOverTime,
    PresentOverTime,
    LastOverTime,
    FirstOverTime,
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
fn min_pts(f: Function) -> usize {
    use Function::*;
    match f {
        Rate | Increase | Delta | Irate | Idelta | Deriv | PredictLinear => 2,
        _ => 1,
    }
}
pub(super) fn window_lo(start: i64, window: i64) -> Option<i64> {
    start.checked_sub(window)?.checked_add(1)
}
pub(super) fn check_param(f: Function, p: Option<f64>) -> Result<()> {
    let ok = match f {
        Function::QuantileOverTime => p.is_some_and(|q| q.is_finite() && (0.0..=1.0).contains(&q)),
        Function::PredictLinear => p.is_some_and(f64::is_finite),
        _ => true,
    };
    ensure!(ok, Unsupported);
    Ok(())
}
#[derive(Default, Clone, Copy)]
struct Bounds(usize, usize, [f64; 4]);
#[derive(Default)]
struct State {
    grid: Option<(i64, i64, usize)>,
    dense: bool,
    bin_width: Option<usize>,
    input: Vec<u64>,
    pts: Vec<Point24>,
    var4: Vec<Option<f64>>,
    events: Vec<usize>,
    bins: Vec<f64>,
    row: Vec<f64>,
    extrema: Vec<(usize, f64)>,
}
pub(crate) struct Windows {
    function: Function,
    op: Aggregate,
    /// Unshifted evaluation start (required by `predict_linear` — Fix B1).
    eval_start: i64,
    span: (i64, i64, i64, f64),
    param: f64,
    bounds: Vec<Bounds>,
    s: State,
}
fn adv(mut i: usize, n: usize, f: impl Fn(usize) -> bool) -> usize {
    while i < n && f(i) {
        i += 1;
    }
    i
}
fn pick_extreme(max: bool, vec_ok: bool, bits: &[u64]) -> f64 {
    match (vec_ok, max) {
        (true, true) => extreme::<true>(bits),
        (true, false) => extreme::<false>(bits),
        _ => bits[1..].iter().fold(f64::from_bits(bits[0]), |b, &v| {
            let x = f64::from_bits(v);
            let ok = if max { x > b } else { x < b };
            if ok { x } else { b }
        }),
    }
}
fn build_pts(
    bs: &[Bounds],
    (s, bits): (&Span, &[u64]),
    pts: &mut Vec<Point24>,
    var4: Option<(&mut Vec<Option<f64>>, bool)>,
) -> usize {
    pts.clear();
    let lo0 = bs.first().map_or(0, |b| b.0);
    let hi_end = bs.last().map_or(0, |b| b.1).min(bits.len());
    for (k, &w) in bits[lo0..hi_end].iter().enumerate() {
        let ts = if var4.is_some() { 0 } else { s.time(lo0 + k) };
        let val = f64::from_bits(w);
        pts.push(Point24 { ts, val, st: 0 });
    }
    if let Some((out, sd)) = var4 {
        out.clear();
        out.resize(bs.len(), None);
        let mut i = 0;
        while i + 4 <= bs.len() {
            let [b0, b1, b2, b3] = [bs[i], bs[i + 1], bs[i + 2], bs[i + 3]];
            let w = b0.1 - b0.0;
            if w < 4 || ![b1, b2, b3].iter().all(|b| b.1 - b.0 == w) {
                i += 1;
                continue;
            }
            let sl = |b: Bounds| &pts[b.0 - lo0..b.1 - lo0];
            let res = welford_var4(sl(b0), sl(b1), sl(b2), sl(b3));
            for (k, a) in res.into_iter().enumerate() {
                if let Some(a) = a {
                    let v = (a / w as f64).max(0.0);
                    out[i + k] = Some(if sd { v.sqrt() } else { v });
                }
            }
            i += 4;
        }
    }
    lo0
}
impl Windows {
    fn build(
        (function, op, param): (Function, Aggregate, Option<f64>),
        (eval_start, start, step, window, steps): (i64, i64, i64, i64, usize),
    ) -> Result<Self> {
        ensure!((1..=11_001).contains(&steps), "invalid batch range");
        let ok = window > 0 && window_lo(start, window).is_some();
        ensure!(ok, Unsupported);
        check_param(function, param)?;
        let secs = (window / 1000) as f64 + ((window % 1000) * 1_000_000) as f64 / 1e9;
        Ok(Self {
            function,
            op,
            eval_start,
            span: (start, step, window, secs),
            param: param.unwrap_or(0.),
            bounds: vec![Bounds::default(); steps],
            s: State::default(),
        })
    }
    pub(super) fn new(p: &Plan) -> Result<Self> {
        let d = p.end - p.start;
        let extra = if p.step > 0 { d / p.step } else { 0 };
        let g = (p.start, p.start, p.step, p.window, extra as usize + 1);
        Self::build((p.function, p.aggregate, p.param), g)
    }
    pub fn from_morsel_req(req: &WindowMorselReq) -> Result<(Self, i64, i64)> {
        use Function as F;
        ensure!(req.step_params.is_none(), Unsupported);
        let w = req.window_ms;
        let (f, param, win) = match req.op {
            W::VectorSelector { lookback_ms } => (F::Selector, None, lookback_ms),
            W::Timestamp { lookback_ms } => (F::Timestamp, None, lookback_ms),
            W::PredictLinear(t) => (F::PredictLinear, Some(t), w),
            W::QuantileOverTime(q) => (F::QuantileOverTime, Some(q), w),
            W::Rate => (F::Rate, None, w),
            W::Increase => (F::Increase, None, w),
            W::Delta => (F::Delta, None, w),
            W::Irate => (F::Irate, None, w),
            W::Idelta => (F::Idelta, None, w),
            W::Resets => (F::Resets, None, w),
            W::Changes => (F::Changes, None, w),
            W::CountOverTime => (F::CountOverTime, None, w),
            W::PresentOverTime => (F::PresentOverTime, None, w),
            W::LastOverTime => (F::LastOverTime, None, w),
            W::FirstOverTime => (F::FirstOverTime, None, w),
            W::MinOverTime => (F::MinOverTime, None, w),
            W::MaxOverTime => (F::MaxOverTime, None, w),
            W::SumOverTime => (F::SumOverTime, None, w),
            W::AvgOverTime => (F::AvgOverTime, None, w),
            W::Deriv => (F::Deriv, None, w),
            W::StddevOverTime => (F::StddevOverTime, None, w),
            _ => (F::StdvarOverTime, None, w),
        };
        let g = req.grid;
        let adj_s = g.start_ms.checked_sub(req.offset_ms).ok_or(Unsupported)?;
        let adj_e = g.end_ms.checked_sub(req.offset_ms).ok_or(Unsupported)?;
        let ok = adj_s >= 0 && adj_e >= adj_s && adj_e < i64::MAX - g.step_ms;
        ensure!(ok, Unsupported);
        let lo = window_lo(adj_s, win).ok_or(Unsupported)?;
        let spec = (g.start_ms, adj_s, g.step_ms, win, g.count);
        Ok((Self::build((f, Aggregate::Plain, param), spec)?, lo, adj_e))
    }
    pub fn steps(&self) -> usize {
        self.bounds.len()
    }
    fn prepare(&mut self, s: &Span) {
        use Function::*;
        let n = s.len();
        if n == 0 {
            (self.s.grid, self.s.dense, self.s.bin_width) = (None, false, None);
            return self.bounds.iter_mut().for_each(|b| (b.0, b.1) = (0, 0));
        }
        let grid = (s.time(0), s.stride(), n);
        if self.s.grid == Some(grid) {
            return;
        }
        self.s.grid = (grid.1 > 0).then_some(grid);
        let (f, (start0, step, win, secs)) = (self.function, self.span);
        let (min_pts, mut lo, mut hi) = (min_pts(f), 0, 0);
        self.s.dense = true;
        for (i, b) in self.bounds.iter_mut().enumerate() {
            let t = start0 + i as i64 * step;
            let start = t.saturating_sub(win);
            lo = adv(lo, n, |k| s.time(k) <= start);
            hi = adv(hi.max(lo), n, |k| s.time(k) <= t);
            (b.0, b.1) = (lo, hi);
            self.s.dense &= hi - lo >= min_pts;
            if hi - lo >= 2 && matches!(f, Rate | Delta | Increase) {
                let (first, last) = (s.time(lo), s.time(hi - 1));
                let sm = (last - first) as f64 / 1000.;
                let avg = sm / (hi - lo - 1) as f64;
                let adj = |ms: i64| {
                    let d = ms as f64 / 1000.;
                    if d >= avg * 1.1 { avg / 2. } else { d }
                };
                let (l, r) = (adj(first - start), adj(t - last));
                let fac = (sm + l + r) / sm;
                b.2 = [sm, l, r, if f == Rate { fac / secs } else { fac }];
            }
        }
        let bin_op = matches!(f, MinOverTime | MaxOverTime | SumOverTime | AvgOverTime);
        self.s.bin_width = None;
        if self.s.dense && self.bounds.len() >= 8 && self.s.grid.is_some() && bin_op {
            let (f0, w) = (self.bounds[0], self.bounds[1].0 - self.bounds[0].0);
            let same = |p: &[Bounds]| p[0].0 + w == p[1].0 && p[0].1 + w == p[1].1;
            let ok = (8..=256).contains(&w) && (f0.1 - f0.0).is_multiple_of(w);
            self.s.bin_width = (ok && self.bounds.windows(2).all(same)).then_some(w);
        }
    }
    pub fn prepare_span(&mut self, s: &Span) -> bool {
        self.prepare(s);
        self.s.dense && !matches!(self.function, Function::Irate | Function::Idelta)
    }
    pub fn eval_prepared_with(
        &mut self,
        s: &Span,
        check: impl Fn() -> Result<()>,
        mut emit: impl FnMut(usize, f64),
    ) -> Result<()> {
        use Function::*;
        self.s.events.clear();
        let (op, step_ms, secs, bs) = (self.function, self.span.1, self.span.3, &self.bounds);
        let exact_sum = matches!(op, SumOverTime | AvgOverTime) && s.exact_sum(&mut self.s.input);
        let asc_ep =
            s.ascending() && matches!(op, Rate | Increase | Resets | MaxOverTime | MinOverTime);
        let ep = asc_ep
            || matches!(op, Selector | Timestamp | LastOverTime | FirstOverTime)
            || matches!(op, Delta | Irate | Idelta);
        let (mut bin_w, mut reducer) = (None, None);
        let pk = !ep && (exact_sum || matches!(op, MinOverTime | MaxOverTime));
        if pk && let Some((c, off)) = s.packed() {
            if let (Some(w), Some(last)) = (self.s.bin_width, bs.last()) {
                let st = if op == MinOverTime {
                    Stat::Min
                } else {
                    Stat::Max
                };
                let st = if exact_sum { Stat::Sum } else { st };
                c.bins(off + bs[0].0..off + last.1, w, st, &mut self.s.bins);
                bin_w = Some(w);
            } else {
                let em = [160, 128, 64, 64][c.width - 1];
                let pm = 32 << usize::from(c.width == 1);
                let min = if exact_sum { em } else { pm };
                reducer = (s.len() >= bs.len().saturating_mul(min)).then_some((c, off));
            }
        }
        let count_op = matches!(op, CountOverTime | PresentOverTime);
        let no_bits = ep || bin_w.is_some() || reducer.is_some() || count_op;
        let inp = &mut self.s.input;
        let bits = if no_bits { &[][..] } else { s.bits(inp) };
        let val = |i: usize| f64::from_bits(if ep { s.word(i) } else { bits[i] });
        if op == Changes || (!s.ascending() && matches!(op, Rate | Increase | Resets)) {
            steps::events(bits, op == Changes, &mut self.s.events);
        }
        let v4_op = matches!(op, StddevOverTime | StdvarOverTime);
        let var4 = v4_op && bs.len() >= 4 && zm_core::kernel::enabled() && !bits.is_empty();
        let mut pts_base = 0;
        if matches!(op, Deriv | PredictLinear) || var4 {
            let v4 = var4.then_some((&mut self.s.var4, op == StddevOverTime));
            pts_base = build_pts(bs, (s, bits), &mut self.s.pts, v4);
        }
        let (mut first, mut end, mut front, mut next) = (0, 0, 0, 0);
        let (mut cut, mut prev_lo, mut prev_hi, mut running) = (0, 0, 0, 0.);
        let (min_pts, mut q_buf) = (min_pts(op), Vec::new());
        self.s.extrema.clear();
        let (ex, bins, ev) = (&mut self.s.extrema, &self.s.bins, &self.s.events);
        let (pts, var4s) = (&self.s.pts, &self.s.var4);
        for (i, b) in bs.iter().enumerate() {
            if i > 0 && i % 256 == 0 {
                check()?;
            }
            let (lo, hi) = (b.0, b.1);
            if hi - lo < min_pts {
                continue;
            }
            first = adv(first, ev.len(), |k| ev[k] < lo);
            end = adv(end.max(first), ev.len(), |k| ev[k] < hi - 1);
            let f = match op {
                CountOverTime => (hi - lo) as f64,
                PresentOverTime => 1.,
                Resets | Changes => (end - first) as f64,
                Selector | LastOverTime => val(hi - 1),
                Timestamp => s.time(hi - 1) as f64 / 1000.0,
                FirstOverTime => val(lo),
                Irate | Idelta => {
                    let dt = s.time(hi - 1) - s.time(hi - 2);
                    if dt == 0 {
                        continue;
                    }
                    let (lv, pv, dt_s) = (val(hi - 1), val(hi - 2), dt as f64 / 1000.);
                    let d = if op == Irate && lv < pv { lv } else { lv - pv };
                    if op == Irate { d / dt_s } else { d }
                }
                MaxOverTime if s.ascending() => val(hi - 1),
                MinOverTime if s.ascending() => val(lo),
                MinOverTime | MaxOverTime => {
                    let max = op == MaxOverTime;
                    front = adv(front, ex.len(), |k| ex[k].0 < lo);
                    if front == ex.len() {
                        ex.clear();
                        front = 0;
                    }
                    next = next.max(lo);
                    while next < hi {
                        let stop = if let Some(w) = bin_w {
                            next + w
                        } else {
                            cut = adv(cut, bs.len(), |k| bs[k].0 <= next);
                            bs.get(cut).map_or(hi, |b| b.0.min(hi))
                        };
                        let cand = match (bin_w, reducer) {
                            (Some(w), _) => bins[(next - bs[0].0) / w],
                            (_, Some((c, o))) => {
                                let r = c.reduce(o + next..o + stop);
                                if max { r.max } else { r.min }
                            }
                            _ => pick_extreme(max, s.vector_extrema(), &bits[next..stop]),
                        };
                        let worse = |t: f64| if max { t < cand } else { t > cand };
                        while ex.len() > front && worse(ex.last().unwrap().1) {
                            ex.pop();
                        }
                        ex.push((next, cand));
                        next = stop;
                    }
                    ex[front].1
                }
                SumOverTime | AvgOverTime => {
                    let (avg, n) = (op == AvgOverTime, (hi - lo) as f64);
                    if !exact_sum {
                        let (mut sum, mut c) = (if avg { val(lo) } else { 0. }, 0.);
                        for &w in &bits[lo + usize::from(avg)..hi] {
                            add(&mut sum, &mut c, f64::from_bits(w));
                        }
                        if avg { sum / n + c / n } else { sum + c }
                    } else {
                        if let Some(w) = bin_w {
                            let k = (hi - lo) / w;
                            running = if i == 0 {
                                bins[..k].iter().sum()
                            } else {
                                running - bins[i - 1] + bins[i + k - 1]
                            };
                        } else {
                            let seg = |a, b| match reducer {
                                Some((c, o)) => c.reduce(o + a..o + b).sum,
                                None => sum_exact(&bits[a..b]),
                            };
                            let (r, p) = (running, prev_lo);
                            running = if lo >= prev_hi { 0. } else { r - seg(p, lo) };
                            running += seg(prev_hi.max(lo), hi);
                            (prev_lo, prev_hi) = (lo, hi);
                        }
                        if avg { running / n } else { running }
                    }
                }
                Rate | Increase | Delta => {
                    let (start, [sampled, left, right, mut factor]) = (val(lo), b.2);
                    let evs = &ev[first..end];
                    let change = evs.iter().fold(val(hi - 1) - start, |c, &r| c + val(r));
                    if op != Delta && change > 0. && start >= 0. {
                        let zero = sampled * (start / change);
                        if zero < left {
                            let f2 = (sampled + zero + right) / sampled;
                            factor = if op == Rate { f2 / secs } else { f2 };
                        }
                    }
                    change * factor
                }
                Deriv | PredictLinear => {
                    let t = self.eval_start + i as i64 * step_ms;
                    let pt = (op == PredictLinear).then_some((self.param, t));
                    linear_regression_points(&pts[lo - pts_base..hi - pts_base], pt)
                }
                StddevOverTime | StdvarOverTime if var4 && var4s[i].is_some() => var4s[i].unwrap(),
                StddevOverTime | StdvarOverTime => {
                    let (mut acc, sl) = (WelfordAcc::default(), &bits[lo..hi]);
                    sl.iter().for_each(|&w| acc.push(f64::from_bits(w)));
                    ensure!(!acc.non_finite, Unsupported);
                    acc.finish(op == StddevOverTime)
                }
                QuantileOverTime => {
                    q_buf.clear();
                    q_buf.extend(bits[lo..hi].iter().map(|&w| f64::from_bits(w)));
                    calc_quantile(self.param, &mut q_buf)
                }
            };
            ensure!(f.is_finite(), Unsupported);
            emit(i, f);
        }
        Ok(())
    }
    pub(super) fn evaluate(
        &mut self,
        s: &Span,
        g: &mut Group,
        chk: impl Fn() -> Result<()>,
    ) -> Result<()> {
        self.prepare(s);
        if !self.s.dense && g.3.is_empty() {
            g.3.resize(g.1.len(), g.2);
        }
        let dense = g.3.is_empty();
        let sum_op = matches!(self.op, Aggregate::Sum | Aggregate::Avg);
        let acc = dense && g.2 > 0 && sum_op && g.1.len() >= 8;
        g.2 += u32::from(dense);
        if acc {
            let mut row = std::mem::take(&mut self.s.row);
            row.clear();
            row.reserve(g.1.len());
            let res = self.eval_prepared_with(s, chk, |_, f| row.push(f));
            if res.is_ok() {
                steps::accumulate(&mut g.1, &row);
            }
            self.s.row = row;
            return res;
        }
        let op = self.op;
        self.eval_prepared_with(s, chk, |i, f| {
            if !dense {
                g.3[i] += 1;
            }
            g.1[i].push(op, f, if dense { g.2 } else { g.3[i] });
        })
    }
}

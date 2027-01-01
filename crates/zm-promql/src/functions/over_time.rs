//! Shared zero-copy slice-level range window kernels AND unified single-pass series evaluator
//! (reused by `eval/scan.rs`, `eval/subquery.rs`, AND `zm-cluster/src/query/morsel.rs`).
use super::rate::{
    interpolate_histograms, maybe_warn_not_counter_name, warn_float_hist_mix, warn_hist_schema_mix,
};
use crate::{
    aggregators::{AvgAcc, WelfordAcc, calc_quantile, kahan_add, warn_quantile_param},
    eval::matrix_window_bounds,
    histogram::{CounterResetHint, HistAccumulator},
    value::{
        Annotations, FPoint, HPoint, SampleValue, WindowMorselReq, WindowOp, go_quote_bytes,
        is_stale_nan,
    },
};
use std::borrow::Cow;

#[derive(Default)]
pub struct BorrowedRangeScratch {
    vals: Vec<f64>,
}

pub struct WinCtx<'a> {
    pub metric_name: &'a str,
    pub arg_pos: usize,
    pub param_pos: usize,
    pub ts: i64,
    pub range_start: i64,
    pub range_end: i64,
    pub lookback_ms: i64,
    pub anchored: bool,
    pub smoothed: bool,
    pub use_st: bool,
}

#[derive(Default)]
pub struct SeriesWindowOut {
    pub f_out: Vec<(u32, f64)>,
    pub h_out: Vec<(u32, HPoint)>,
    pub total_queryable: usize,
    pub samples_read: usize,
    pub max_win: usize,
    pub annos: Annotations,
}
impl SeriesWindowOut {
    pub fn with_capacity(steps: usize) -> Self {
        Self {
            f_out: Vec::with_capacity(steps.min(256)),
            ..Default::default()
        }
    }
    #[inline]
    fn record_point(&mut self, sz: usize) {
        self.total_queryable += sz;
        self.samples_read += sz;
        self.max_win = self.max_win.max(sz);
    }
}

pub fn linear_regression_points(
    slice: &[zm_core::kernel::promql::Point24],
    predict_t: Option<(f64, i64)>,
) -> f64 {
    let (n, y0) = (slice.len() as f64, slice[0].val);
    let (slope, intercept) = if slice[1..].iter().all(|p| p.val == y0) {
        if y0.is_infinite() {
            (f64::NAN, f64::NAN)
        } else {
            (0.0, y0)
        }
    } else {
        let t0 = predict_t.map_or(slice[0].ts, |(_, ts)| ts);
        let (sx, sy, sxy, sx2) = zm_core::kernel::promql::linear_regression(slice, t0);
        let slope = (sxy - sx * sy / n) / (sx2 - sx * sx / n);
        (slope, sy / n - slope * sx / n)
    };
    predict_t.map_or(slope, |(t_secs, _)| slope * t_secs + intercept)
}

fn eval_float_only(
    op: WindowOp,
    f: &[FPoint],
    ctx: &WinCtx<'_>,
    warned: &mut bool,
    scratch: &mut BorrowedRangeScratch,
    annos: &mut Annotations,
) -> Option<f64> {
    if f.is_empty() {
        return None;
    }
    match op {
        WindowOp::VectorSelector { .. } | WindowOp::LastOverTime => Some(f.last()?.val),
        WindowOp::Timestamp { .. } => Some((f.last()?.ts as f64) / 1000.0),
        WindowOp::FirstOverTime => Some(f[0].val),
        WindowOp::Deriv => {
            (f.len() >= 2).then(|| linear_regression_points(FPoint::as_point24_slice(f), None))
        }
        WindowOp::PredictLinear(t) => (f.len() >= 2)
            .then(|| linear_regression_points(FPoint::as_point24_slice(f), Some((t, ctx.ts)))),
        WindowOp::StddevOverTime | WindowOp::StdvarOverTime => {
            let mut w = WelfordAcc::default();
            f.iter().for_each(|p| w.push(p.val));
            Some(w.finish(op == WindowOp::StddevOverTime))
        }
        WindowOp::MinOverTime | WindowOp::MaxOverTime => {
            Some(zm_core::kernel::promql::point24_extrema(
                FPoint::as_point24_slice(f),
                op == WindowOp::MaxOverTime,
            ))
        }
        WindowOp::SumOverTime => {
            let (mut s, mut c) = (f[0].val, 0.0);
            f[1..].iter().for_each(|p| kahan_add(&mut s, &mut c, p.val));
            Some(s + c)
        }
        WindowOp::AvgOverTime => {
            let mut a = AvgAcc::default();
            f.iter().for_each(|p| a.push(p.val));
            Some(a.finish())
        }
        WindowOp::QuantileOverTime(q) => {
            warn_quantile_param(q, ctx.param_pos, annos);
            scratch.vals.clear();
            scratch.vals.extend(f.iter().map(|p| p.val));
            Some(calc_quantile(q, &mut scratch.vals))
        }
        WindowOp::Rate | WindowOp::Increase | WindowOp::Delta => {
            let is_cnt = op != WindowOp::Delta;
            let val = ctx.float_rate(f, is_cnt, op == WindowOp::Rate, annos);
            if val.is_some() && is_cnt && !*warned {
                *warned = true;
                maybe_warn_not_counter_name(ctx.metric_name, ctx.arg_pos, annos);
            }
            val
        }
        _ => None,
    }
}

pub fn eval_window_mixed_slice(
    op: WindowOp,
    f: &[FPoint],
    h: &[HPoint],
    ctx: &WinCtx<'_>,
    warned: &mut bool,
    scratch: &mut BorrowedRangeScratch,
    annos: &mut Annotations,
) -> Option<SampleValue> {
    if f.is_empty() && h.is_empty() {
        return None;
    }
    match op {
        WindowOp::CountOverTime => Some(SampleValue::Float((f.len() + h.len()) as f64)),
        WindowOp::PresentOverTime => Some(SampleValue::Float(1.0)),
        WindowOp::Irate | WindowOp::Idelta => ctx.instant_rate(f, h, op == WindowOp::Irate, annos),
        WindowOp::Resets | WindowOp::Changes => ctx
            .count_events(f, h, op == WindowOp::Changes)
            .map(SampleValue::Float),
        _ if h.is_empty() => {
            eval_float_only(op, f, ctx, warned, scratch, annos).map(SampleValue::Float)
        }
        WindowOp::LastOverTime | WindowOp::FirstOverTime => {
            let last = op == WindowOp::LastOverTime;
            let (fp, hp) = if last {
                (f.last(), h.last())
            } else {
                (f.first(), h.first())
            };
            match (fp, hp) {
                (Some(fp), Some(hp)) if (last && hp.ts > fp.ts) || (!last && hp.ts < fp.ts) => {
                    Some(SampleValue::Histogram(Box::new(hp.hist.clone())))
                }
                (Some(fp), _) => Some(SampleValue::Float(fp.val)),
                (None, Some(hp)) => Some(SampleValue::Histogram(Box::new(hp.hist.clone()))),
                (None, None) => None,
            }
        }
        WindowOp::MinOverTime
        | WindowOp::MaxOverTime
        | WindowOp::StddevOverTime
        | WindowOp::StdvarOverTime
        | WindowOp::Deriv
        | WindowOp::PredictLinear(_)
        | WindowOp::QuantileOverTime(_) => {
            if let WindowOp::QuantileOverTime(q) = op
                && f.is_empty()
            {
                warn_quantile_param(q, ctx.param_pos, annos);
            }
            if !f.is_empty() {
                let qn = go_quote_bytes(ctx.metric_name.as_bytes());
                let msg = format!(
                    "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {qn}"
                );
                annos.info_at(msg, ctx.arg_pos.min(ctx.param_pos));
            }
            eval_float_only(op, f, ctx, warned, scratch, annos).map(SampleValue::Float)
        }
        WindowOp::SumOverTime | WindowOp::AvgOverTime => {
            if !f.is_empty() {
                warn_float_hist_mix(ctx.metric_name, ctx.arg_pos, annos);
                return None;
            }
            let mut acc = HistAccumulator::new(h[0].hist.clone(), op == WindowOp::AvgOverTime);
            for hp in &h[1..] {
                if acc.add(&hp.hist).is_err() {
                    warn_hist_schema_mix(ctx.metric_name, ctx.arg_pos, annos);
                    return None;
                }
            }
            if acc.counter_reset_collision() {
                annos.warn_at(
                    "PromQL warning: conflicting counter resets during histogram aggregation",
                    ctx.arg_pos,
                );
            }
            if acc.reconciled() {
                annos.info_at(
                    "PromQL info: mismatched custom buckets were reconciled during aggregation",
                    ctx.arg_pos,
                );
            }
            Some(SampleValue::Histogram(Box::new(acc.finish())))
        }
        WindowOp::Rate | WindowOp::Increase | WindowOp::Delta => {
            if !f.is_empty() {
                warn_float_hist_mix(ctx.metric_name, ctx.arg_pos, annos);
                return None;
            }
            ctx.hist_rate(h, op != WindowOp::Delta, op == WindowOp::Rate, annos)
                .map(|x| SampleValue::Histogram(Box::new(x)))
        }
        WindowOp::VectorSelector { .. } | WindowOp::Timestamp { .. } => None,
    }
}

#[inline]
fn with_hint(p: &HPoint, stats_hint: bool) -> HPoint {
    let mut hp = p.clone();
    if stats_hint && hp.reset_from_prior && hp.hist.counter_reset_hint == CounterResetHint::Unknown
    {
        hp.hist.counter_reset_hint = CounterResetHint::CounterReset;
    }
    hp
}

fn adv_hi<T>(sl: &[T], ts: impl Fn(&T) -> i64, mono: bool, p: &mut usize, et: i64) -> usize {
    if mono {
        while *p < sl.len() && ts(&sl[*p]) <= et {
            *p += 1;
        }
        *p
    } else {
        sl.partition_point(|x| ts(x) <= et)
    }
}

fn adv_win<T>(
    sl: &[T],
    ts: impl Fn(&T) -> i64,
    mono: bool,
    p: &mut (usize, usize),
    rs: i64,
    et: i64,
    req: &WindowMorselReq,
) -> (usize, usize) {
    if mono {
        while p.0 < sl.len() && ts(&sl[p.0]) <= rs {
            p.0 += 1;
        }
        p.1 = p.1.max(p.0);
        while p.1 < sl.len() && ts(&sl[p.1]) <= et {
            p.1 += 1;
        }
        *p
    } else {
        matrix_window_bounds(sl, ts, rs, et, req.lookback_ms, req.anchored, req.smoothed)
    }
}

fn adv_sm<T>(
    sl: &[T],
    ts: impl Fn(&T) -> i64,
    mono: bool,
    p: &mut (usize, usize, usize),
    lo: i64,
    et: i64,
    hi: i64,
) -> (usize, usize, usize) {
    let n = sl.len();
    if n == 0 {
        return (0, 0, 0);
    }
    if mono {
        while p.0 < n && ts(&sl[p.0]) <= lo {
            p.0 += 1;
        }
        p.2 = p.2.max(p.0);
        while p.2 < n && ts(&sl[p.2]) <= hi {
            p.2 += 1;
        }
        p.1 = p.1.max(p.0);
        while p.1 < p.2 && ts(&sl[p.1]) < et {
            p.1 += 1;
        }
        *p
    } else {
        let l = sl.partition_point(|x| ts(x) <= lo);
        let h = sl.partition_point(|x| ts(x) <= hi);
        (l, l + sl[l..h].partition_point(|x| ts(x) < et), h)
    }
}

fn eval_smoothed_selector(
    floats: &[FPoint],
    histograms: &[HPoint],
    req: &WindowMorselReq,
    metric_name: &mut dyn FnMut() -> String,
    out: &mut SeriesWindowOut,
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let (grid, mono, mut cached) = (req.grid, req.pinned_ts.is_none(), None::<String>);
    let clean_f: Cow<'_, [FPoint]> = if floats.iter().any(|p| is_stale_nan(p.val)) {
        Cow::Owned(
            floats
                .iter()
                .copied()
                .filter(|p| !is_stale_nan(p.val))
                .collect(),
        )
    } else {
        Cow::Borrowed(floats)
    };
    let clean_h: Vec<&HPoint> = histograms.iter().filter(|p| !p.hist.is_stale()).collect();
    let (mut fp, mut hp) = ((0, 0, 0), (0, 0, 0));
    for step in 0..grid.count {
        if step % 64 == 0 {
            check()?;
        }
        let ts = grid.ts(step);
        let et = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
        let (lo, hi) = (
            et.saturating_sub(req.lookback_ms),
            et.saturating_add(req.lookback_ms),
        );
        let (fl, fc, fh) = adv_sm(&clean_f, |p| p.ts, mono, &mut fp, lo, et, hi);
        let (hl, hc, hh) = adv_sm(&clean_h, |p| p.ts, mono, &mut hp, lo, et, hi);
        if fl < fh && hl < hh {
            warn_float_hist_mix(
                cached.get_or_insert_with(&mut *metric_name),
                req.arg_pos,
                &mut out.annos,
            );
        } else if hl < hh {
            let h_opt = if hc < hh && clean_h[hc].ts == et {
                Some(clean_h[hc].hist.clone())
            } else if hc > hl && hc < hh {
                let (a, b) = (clean_h[hc - 1], clean_h[hc]);
                if a.hist.is_custom() != b.hist.is_custom() {
                    warn_hist_schema_mix(
                        cached.get_or_insert_with(&mut *metric_name),
                        req.arg_pos,
                        &mut out.annos,
                    );
                    None
                } else {
                    let is_cnt = a.hist.counter_reset_hint != CounterResetHint::GaugeType
                        || b.hist.counter_reset_hint != CounterResetHint::GaugeType;
                    interpolate_histograms(&a.hist, a.ts, &b.hist, b.ts, et, is_cnt)
                        .ok()
                        .map(|mut x| {
                            x.counter_reset_hint = CounterResetHint::Unknown;
                            x
                        })
                }
            } else if hc > hl {
                let mut x = clean_h[hc - 1].hist.clone();
                x.counter_reset_hint = CounterResetHint::Unknown;
                Some(x)
            } else {
                None
            };
            if let Some(hist) = h_opt {
                out.record_point(hist.sample_size());
                out.h_out.push((step as u32, HPoint::at(ts, hist)));
            }
        } else if fl < fh {
            let v_opt = if fc < fh && clean_f[fc].ts == et {
                Some(clean_f[fc].val)
            } else if fc > fl && fc < fh {
                let (a, b) = (clean_f[fc - 1], clean_f[fc]);
                Some(
                    a.val
                        + (b.val - a.val) * ((i128::from(et) - i128::from(a.ts)) as f64)
                            / ((i128::from(b.ts) - i128::from(a.ts)) as f64),
                )
            } else if fc > fl {
                Some(clean_f[fc - 1].val)
            } else {
                None
            };
            if let Some(v) = v_opt {
                out.record_point(1);
                out.f_out.push((step as u32, v));
            }
        }
    }
    Ok(())
}

pub fn eval_series_window_slice(
    floats: &[FPoint],
    histograms: &[HPoint],
    req: &WindowMorselReq,
    metric_name: &mut dyn FnMut() -> String,
    scratch: &mut BorrowedRangeScratch,
    out: &mut SeriesWindowOut,
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let grid = req.grid;
    if req.op.is_selector() {
        let is_ts = matches!(req.op, WindowOp::Timestamp { .. });
        if !is_ts && req.smoothed {
            return eval_smoothed_selector(floats, histograms, req, metric_name, out, check);
        }
        let (mono, mut f_hi, mut h_hi) = (req.pinned_ts.is_none(), 0, 0);
        for step in 0..grid.count {
            if step % 64 == 0 {
                check()?;
            }
            let ts = grid.ts(step);
            let et = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
            let lo = et.saturating_sub(req.lookback_ms);
            let fi = adv_hi(floats, |p| p.ts, mono, &mut f_hi, et);
            let f_cand = fi.checked_sub(1).map(|i| floats[i]).filter(|p| p.ts > lo);
            let h_cand = (!histograms.is_empty())
                .then(|| {
                    adv_hi(histograms, |p| p.ts, mono, &mut h_hi, et)
                        .checked_sub(1)
                        .map(|i| &histograms[i])
                        .filter(|p| p.ts > lo)
                })
                .flatten();
            match (f_cand, h_cand) {
                (Some(fp), ho) if ho.is_none_or(|hp| fp.ts >= hp.ts) => {
                    if !is_stale_nan(fp.val) {
                        out.record_point(1);
                        out.f_out.push((
                            step as u32,
                            if is_ts {
                                (fp.ts as f64) / 1000.0
                            } else {
                                fp.val
                            },
                        ));
                    }
                }
                (_, Some(hp)) if !hp.hist.is_stale() => {
                    out.total_queryable += 1;
                    out.samples_read += 1;
                    if is_ts {
                        out.max_win = out.max_win.max(1);
                        out.f_out.push((step as u32, (hp.ts as f64) / 1000.0));
                    } else {
                        out.max_win = out.max_win.max(hp.hist.sample_size());
                        let mut h = with_hint(hp, req.stats_hint_mode);
                        h.ts = ts;
                        out.h_out.push((step as u32, h));
                    }
                }
                _ => {}
            }
        }
        return Ok(());
    }

    let mono = req.pinned_ts.is_none() && !req.anchored && !req.smoothed;
    let has_stale_f = floats.iter().any(|p| is_stale_nan(p.val));
    let pre_filter_f = !has_stale_f || (!req.anchored && !req.smoothed);
    let clean_f: Cow<'_, [FPoint]> = if has_stale_f && pre_filter_f {
        Cow::Owned(
            floats
                .iter()
                .copied()
                .filter(|p| !is_stale_nan(p.val))
                .collect(),
        )
    } else {
        Cow::Borrowed(floats)
    };
    let (mut f_ptrs, mut h_ptrs, mut warned) = ((0, 0), (0, 0), false);
    let (mut stale_f, mut stale_h, mut cached_name) = (Vec::new(), Vec::new(), None::<String>);
    let needs_name = req.op.is_counter_rate() || req.use_start_timestamps || !histograms.is_empty();
    let h_sz = |sl: &[HPoint]| sl.iter().map(|h| h.hist.sample_size()).sum::<usize>();

    for step in 0..grid.count {
        if step % 64 == 0 {
            check()?;
        }
        let ts = grid.ts(step);
        let et = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
        let rs = et.saturating_sub(req.window_ms);
        let (flo, fhi) = adv_win(&clean_f, |p| p.ts, mono, &mut f_ptrs, rs, et, req);
        let f_sl: &[FPoint] = if pre_filter_f {
            &clean_f[flo..fhi]
        } else {
            stale_f.clear();
            stale_f.extend(
                clean_f[flo..fhi]
                    .iter()
                    .copied()
                    .filter(|p| !is_stale_nan(p.val)),
            );
            &stale_f
        };
        let h_sl: &[HPoint] = if histograms.is_empty() {
            &[]
        } else {
            let (hlo, hhi) = adv_win(histograms, |p| p.ts, mono, &mut h_ptrs, rs, et, req);
            let need_cp = histograms[hlo..hhi].iter().any(|p| {
                p.hist.is_stale()
                    || (req.stats_hint_mode
                        && p.reset_from_prior
                        && p.hist.counter_reset_hint == CounterResetHint::Unknown)
            });
            if !need_cp {
                &histograms[hlo..hhi]
            } else {
                stale_h.clear();
                stale_h.extend(
                    histograms[hlo..hhi]
                        .iter()
                        .filter(|p| !p.hist.is_stale())
                        .map(|p| with_hint(p, req.stats_hint_mode)),
                );
                &stale_h
            }
        };
        let win = f_sl.len() + h_sz(h_sl);
        if win == 0 {
            continue;
        }
        out.max_win = out.max_win.max(win);
        out.total_queryable += win;
        if step == 0 {
            out.samples_read += win;
        } else if req.pinned_ts.is_none() {
            let cut = et.saturating_sub(grid.step_ms);
            let fs = f_sl.partition_point(|p| p.ts <= cut);
            let hs = h_sl.partition_point(|p| p.ts <= cut);
            out.samples_read += (f_sl.len() - fs) + h_sz(&h_sl[hs..]);
        }
        let step_op = match (req.op, req.step_params.as_deref()) {
            (WindowOp::PredictLinear(_), Some(sp)) => WindowOp::PredictLinear(sp[step]),
            (WindowOp::QuantileOverTime(_), Some(sp)) => WindowOp::QuantileOverTime(sp[step]),
            (op, _) => op,
        };
        let mname = if needs_name {
            cached_name.get_or_insert_with(&mut *metric_name).as_str()
        } else {
            ""
        };
        let wctx = WinCtx {
            metric_name: mname,
            arg_pos: req.arg_pos,
            param_pos: req.param_pos,
            ts,
            range_start: rs,
            range_end: et,
            lookback_ms: req.lookback_ms,
            anchored: req.anchored,
            smoothed: req.smoothed,
            use_st: req.use_start_timestamps,
        };
        if let Some(val) = eval_window_mixed_slice(
            step_op,
            f_sl,
            h_sl,
            &wctx,
            &mut warned,
            scratch,
            &mut out.annos,
        ) {
            match val {
                SampleValue::Float(v) => out.f_out.push((step as u32, v)),
                SampleValue::Histogram(hist) => {
                    out.h_out.push((step as u32, HPoint::at(ts, *hist)))
                }
            }
        }
    }
    Ok(())
}

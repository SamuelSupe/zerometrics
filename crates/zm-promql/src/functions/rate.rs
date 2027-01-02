//! Slice-level rate, increase, delta, irate, idelta, resets, changes, and start-timestamp kernels.
use super::over_time::WinCtx;
use crate::{
    histogram::{CounterResetHint, FloatHistogram},
    value::{Annotations, FPoint, HPoint, SampleValue, go_quote_bytes},
};
use anyhow::Result;

#[inline]
pub(crate) fn diff_secs(a: i64, b: i64) -> f64 {
    ((i128::from(a) - i128::from(b)) as f64) / 1000.0
}

pub(crate) fn maybe_warn_not_counter_name(name: &str, pos: usize, annos: &mut Annotations) {
    if name.is_empty()
        || ["_total", "_sum", "_count", "_bucket"]
            .iter()
            .any(|s| name.ends_with(s))
    {
        return;
    }
    let qn = go_quote_bytes(name.as_bytes());
    let msg = format!(
        "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {qn}"
    );
    annos.info_at(msg, pos);
}

#[inline]
pub(crate) fn warn_hist_schema_mix(name: &str, pos: usize, annos: &mut Annotations) {
    let qn = go_quote_bytes(name.as_bytes());
    let msg = format!(
        "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {qn}"
    );
    annos.warn_at(msg, pos);
}

#[inline]
pub(crate) fn warn_float_hist_mix(name: &str, pos: usize, annos: &mut Annotations) {
    let qn = go_quote_bytes(name.as_bytes());
    annos.warn_at(
        format!("PromQL warning: encountered a mix of histograms and floats for metric name {qn}"),
        pos,
    );
}

#[inline]
pub(crate) fn is_st_reset(p_st: i64, p_t: i64, c_st: i64, c_t: i64) -> bool {
    if p_st == c_st || c_st == 0 || c_st >= c_t || c_st < p_t {
        return false;
    }
    c_st > p_t || (p_st <= p_t && p_st != 0 && p_st != p_t)
}

#[inline]
fn is_st_reset_after(t: i64, st: i64, dp_t: i64) -> bool {
    st > t && dp_t > t && is_st_reset(t, t, st, dp_t)
}

#[inline]
fn st_overlap(p_st: i64, p_t: i64, c_st: i64) -> bool {
    c_st != 0 && c_st < p_t && c_st != p_st
}

#[inline]
fn hist_reset_at(a: &HPoint, b: &HPoint, use_st: bool) -> bool {
    b.hist.detect_reset(&a.hist) || (use_st && is_st_reset(a.st, a.ts, b.st, b.ts))
}

#[inline]
fn interp_float(p1: FPoint, p2: FPoint, t: i64, is_cnt: bool) -> f64 {
    let y1 = if is_cnt && p2.val < p1.val {
        0.0
    } else {
        p1.val
    };
    y1 + (p2.val - y1) * ((i128::from(t) - i128::from(p1.ts)) as f64)
        / ((i128::from(p2.ts) - i128::from(p1.ts)) as f64)
}

pub fn interpolate_histograms(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_cnt: bool,
) -> Result<FloatHistogram> {
    if t == t1 {
        return Ok(h1.clone());
    }
    if t == t2 {
        return Ok(h2.clone());
    }
    let frac =
        ((i128::from(t) - i128::from(t1)) as f64) / ((i128::from(t2) - i128::from(t1)) as f64);
    let mut res = h2.clone();
    if is_cnt && h2.detect_reset(h1) {
        res.mul(frac);
        return Ok(res);
    }
    res.sub(h1)?;
    res.mul(frac);
    res.add(h1)?;
    Ok(res)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn pick_or_interpolate_edge(
    f: &[FPoint],
    idx: usize,
    edge_ts: i64,
    lb_start: i64,
    smoothed: bool,
    is_cnt: bool,
    use_st: bool,
    is_right: bool,
) -> (f64, i64) {
    let st_of = |i: usize| if use_st { f[i].st } else { 0 };
    let (dp, st) = (f[idx], st_of(idx));
    let mut ret_st = if st > edge_ts { 0 } else { st };
    if (!is_right && dp.ts == edge_ts) || (is_right && dp.ts <= edge_ts) {
        return (dp.val, ret_st);
    }
    let z = |ts| FPoint {
        ts,
        val: 0.0,
        st: 0,
    };
    if (!is_right && dp.ts > edge_ts) || (is_right && idx == 0) {
        if !is_cnt || !is_st_reset_after(lb_start, st, dp.ts) {
            return (dp.val, ret_st);
        }
        let v = if !is_st_reset_after(edge_ts, st, dp.ts) && smoothed {
            interp_float(z(st), dp, edge_ts, is_cnt)
        } else {
            0.0
        };
        return (v, ret_st);
    }
    let (mut a, a_st, mut b, b_st) = if !is_right {
        (dp, st, f[idx + 1], st_of(idx + 1))
    } else {
        (f[idx - 1], st_of(idx - 1), dp, st)
    };
    if is_cnt {
        if is_st_reset_after(edge_ts, b_st, b.ts) {
            b = z(b_st);
            if is_right {
                ret_st = a_st;
            }
        } else if is_st_reset(a_st, a.ts, b_st, b.ts) {
            a = z(b_st);
            if !is_right {
                ret_st = b_st;
            }
        }
    }
    let v = if smoothed {
        interp_float(a, b, edge_ts, is_cnt)
    } else {
        a.val
    };
    (v, ret_st)
}

impl WinCtx<'_> {
    fn warn_hist_kind(&self, is_cnt: bool, annos: &mut Annotations) {
        let exp = if is_cnt { "counter" } else { "gauge" };
        let qn = go_quote_bytes(self.metric_name.as_bytes());
        annos.warn_at(
            format!("PromQL warning: this native histogram metric is not a {exp}: {qn}"),
            self.arg_pos,
        );
    }

    fn hist_op(
        &self,
        dst: &mut FloatHistogram,
        rhs: &FloatHistogram,
        is_sub: bool,
        annos: &mut Annotations,
    ) -> bool {
        let res = if is_sub { dst.sub(rhs) } else { dst.add(rhs) };
        match res {
            Ok((rec, _)) => {
                if rec {
                    let w = if is_sub { "subtraction" } else { "addition" };
                    annos.info_at(
                        format!(
                            "PromQL info: mismatched custom buckets were reconciled during {w}"
                        ),
                        self.arg_pos,
                    );
                }
                true
            }
            Err(_) => {
                warn_hist_schema_mix(self.metric_name, self.arg_pos, annos);
                false
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn extrap(
        &self,
        t0: i64,
        t1: i64,
        st0: i64,
        gaps: usize,
        is_cnt: bool,
        is_rate: bool,
        v0: f64,
        tot: f64,
    ) -> f64 {
        let (mut sampled, mut ds, mut de) = (
            diff_secs(t1, t0),
            diff_secs(t0, self.range_start),
            diff_secs(self.range_end, t1),
        );
        let avg = if gaps > 0 {
            sampled / (gaps as f64)
        } else {
            0.0
        };
        let thr = avg * 1.1;
        if is_cnt && self.use_st && st0 != 0 && st0 > self.range_start && st0 < t0 {
            (ds, sampled) = (0.0, diff_secs(t1, st0));
        } else {
            if ds >= thr {
                ds = avg / 2.0;
            }
            if is_cnt && tot > 0.0 && v0 >= 0.0 {
                ds = ds.min(sampled * (v0 / tot));
            }
        }
        if de >= thr {
            de = avg / 2.0;
        }
        let fac = if sampled == 0.0 {
            1.0
        } else {
            (sampled + ds + de) / sampled
        };
        if is_rate {
            fac / diff_secs(self.range_end, self.range_start)
        } else {
            fac
        }
    }

    pub(crate) fn float_rate(
        &self,
        f: &[FPoint],
        is_cnt: bool,
        is_rate: bool,
        annos: &mut Annotations,
    ) -> Option<f64> {
        if self.anchored || self.smoothed {
            return self.extended_float_rate(f, is_cnt, is_rate);
        }
        let (first, last, gaps) = (*f.first()?, *f.last()?, f.len() - 1);
        let st_anc = is_cnt
            && self.use_st
            && first.st != 0
            && first.st > self.range_start
            && first.st < first.ts;
        if gaps == 0 && !st_anc {
            return None;
        }
        let mut res = last.val - first.val;
        if is_cnt {
            let mut overlap = false;
            for w in f.windows(2) {
                let (p, c) = (w[0], w[1]);
                if self.use_st && !overlap && st_overlap(p.st, p.ts, c.st) {
                    annos.add_start_time_overlap(self.metric_name, self.arg_pos);
                    overlap = true;
                }
                if c.val < p.val || (self.use_st && is_st_reset(p.st, p.ts, c.st, c.ts)) {
                    res += p.val;
                }
            }
            if st_anc {
                res += first.val;
            }
        }
        Some(
            res * self.extrap(
                first.ts, last.ts, first.st, gaps, is_cnt, is_rate, first.val, res,
            ),
        )
    }

    fn extended_float_rate(&self, f: &[FPoint], is_cnt: bool, is_rate: bool) -> Option<f64> {
        if f.is_empty() {
            return None;
        }
        let lb = self.range_start.saturating_sub(self.lookback_ms);
        let st_of = |i: usize| if self.use_st { f[i].st } else { 0 };
        let mut fi = f
            .partition_point(|p| p.ts <= self.range_start)
            .saturating_sub(1);
        let li = if self.smoothed {
            f.partition_point(|p| p.ts < self.range_end)
                .min(f.len() - 1)
        } else {
            f.len() - 1
        };
        if f[li].ts <= self.range_start {
            return None;
        }
        if self.smoothed && f[fi].ts > self.range_end {
            let fst = st_of(fi);
            if !is_cnt
                || !is_st_reset_after(lb, fst, f[fi].ts)
                || is_st_reset_after(self.range_end, fst, f[fi].ts)
            {
                return None;
            }
        }
        let (left, l_st) = pick_or_interpolate_edge(
            f,
            fi,
            self.range_start,
            lb,
            self.smoothed,
            is_cnt,
            self.use_st,
            false,
        );
        let (right, r_st) = pick_or_interpolate_edge(
            f,
            li,
            self.range_end,
            lb,
            self.smoothed,
            is_cnt,
            self.use_st,
            true,
        );
        let mut res = right - left;
        if is_cnt {
            fi += usize::from(f[fi].ts <= self.range_start);
            let end_e = li + usize::from(f[li].ts < self.range_end);
            let (mut pv, mut pt, mut pst) = (left, self.range_start, l_st);
            for (i, &cur) in f.iter().enumerate().take(end_e).skip(fi) {
                let cst = st_of(i);
                if cur.val < pv || is_st_reset(pst, pt, cst, cur.ts) {
                    res += pv;
                }
                (pv, pt, pst) = (cur.val, cur.ts, cst);
            }
            if right < pv || is_st_reset(pst, pt, r_st, self.range_end) {
                res += pv;
            }
        }
        Some(if is_rate {
            res / diff_secs(self.range_end, self.range_start)
        } else {
            res
        })
    }

    pub(crate) fn hist_rate(
        &self,
        h: &[HPoint],
        is_cnt: bool,
        is_rate: bool,
        annos: &mut Annotations,
    ) -> Option<FloatHistogram> {
        if h.is_empty() {
            return None;
        }
        if self.anchored || self.smoothed {
            return self.hist_rate_ext(h, is_cnt, is_rate, annos);
        }
        let (first, last, gaps) = (&h[0], h.last()?, h.len() - 1);
        let st_anc = is_cnt
            && self.use_st
            && first.st != 0
            && first.st > self.range_start
            && first.st < first.ts;
        let mut acc = if gaps == 0 {
            if !st_anc {
                return None;
            }
            if first.hist.counter_reset_hint == CounterResetHint::GaugeType {
                self.warn_hist_kind(true, annos);
            }
            first.hist.clone()
        } else {
            let wrong = if is_cnt {
                h.iter()
                    .any(|hp| hp.hist.counter_reset_hint == CounterResetHint::GaugeType)
            } else {
                first.hist.counter_reset_hint != CounterResetHint::GaugeType
                    || last.hist.counter_reset_hint != CounterResetHint::GaugeType
            };
            if wrong {
                self.warn_hist_kind(is_cnt, annos);
            }
            let rst0 = is_cnt && hist_reset_at(first, &h[1], self.use_st);
            let cref = h[usize::from(rst0)].hist.is_custom();
            if last.hist.is_custom() != cref
                || (is_cnt && h[1..gaps].iter().any(|hp| hp.hist.is_custom() != cref))
            {
                warn_hist_schema_mix(self.metric_name, self.arg_pos, annos);
                return None;
            }
            let mut any_reset = rst0;
            if is_cnt {
                let mut overlap = false;
                for i in 0..gaps {
                    if self.use_st && !overlap && st_overlap(h[i].st, h[i].ts, h[i + 1].st) {
                        annos.add_start_time_overlap(self.metric_name, self.arg_pos);
                        overlap = true;
                    }
                    if i >= usize::from(rst0) && hist_reset_at(&h[i], &h[i + 1], self.use_st) {
                        any_reset = true;
                    }
                }
            }
            if !any_reset && !st_anc {
                let diff_count = last.hist.count + (-first.hist.count);
                let factor = self.extrap(
                    first.ts,
                    last.ts,
                    first.st,
                    gaps,
                    is_cnt,
                    is_rate,
                    first.hist.count,
                    diff_count,
                );
                if let Some(fast) = FloatHistogram::scaled_diff(&last.hist, &first.hist, factor) {
                    return Some(fast);
                }
            }
            let mut res = last.hist.clone();
            if !rst0 && !self.hist_op(&mut res, &first.hist, true, annos) {
                return None;
            }
            if is_cnt && any_reset {
                for i in usize::from(rst0)..gaps {
                    if hist_reset_at(&h[i], &h[i + 1], self.use_st)
                        && !self.hist_op(&mut res, &h[i].hist, false, annos)
                    {
                        return None;
                    }
                }
            }
            if st_anc && !self.hist_op(&mut res, &first.hist, false, annos) {
                return None;
            }
            res
        };
        acc.mul(self.extrap(
            first.ts,
            last.ts,
            first.st,
            gaps,
            is_cnt,
            is_rate,
            first.hist.count,
            acc.count,
        ));
        acc.counter_reset_hint = CounterResetHint::GaugeType;
        Some(acc)
    }

    fn hist_rate_ext(
        &self,
        h: &[HPoint],
        is_cnt: bool,
        is_rate: bool,
        annos: &mut Annotations,
    ) -> Option<FloatHistogram> {
        let fi = h
            .partition_point(|p| p.ts <= self.range_start)
            .saturating_sub(1);
        let li = if self.smoothed {
            h.partition_point(|p| p.ts < self.range_end)
                .min(h.len() - 1)
        } else {
            h.len() - 1
        };
        if h[li].ts <= self.range_start || (self.smoothed && h[fi].ts > self.range_end) {
            return None;
        }
        let sl = &h[fi..=li];
        if sl
            .iter()
            .any(|hp| hp.hist.is_custom() != sl[0].hist.is_custom())
        {
            warn_hist_schema_mix(self.metric_name, self.arg_pos, annos);
            return None;
        }
        if sl
            .iter()
            .any(|hp| (hp.hist.counter_reset_hint == CounterResetHint::GaugeType) == is_cnt)
        {
            self.warn_hist_kind(is_cnt, annos);
        }
        let edge =
            |i: usize, j: usize, fb: usize, tgt: i64, cond: bool| -> Option<FloatHistogram> {
                if cond {
                    interpolate_histograms(&h[i].hist, h[i].ts, &h[j].hist, h[j].ts, tgt, is_cnt)
                        .ok()
                } else {
                    Some(h[fb].hist.clone())
                }
            };
        let left = edge(
            fi,
            fi + 1,
            fi,
            self.range_start,
            self.smoothed && h[fi].ts < self.range_start,
        )?;
        let right = edge(
            li.saturating_sub(1),
            li,
            li,
            self.range_end,
            self.smoothed && li > 0 && h[li].ts > self.range_end,
        )?;
        let mut res = right.clone();
        if !self.hist_op(&mut res, &left, true, annos) {
            return None;
        }
        if is_cnt {
            let is = fi + usize::from(h[fi].ts <= self.range_start);
            let ie = li + usize::from(h[li].ts < self.range_end);
            let (mut prev, mut corr) = (&left, None::<FloatHistogram>);
            let mut add_c = |p: &FloatHistogram, a: &mut Annotations| match &mut corr {
                Some(c) => self.hist_op(c, p, false, a),
                None => {
                    corr = Some(p.clone());
                    true
                }
            };
            for hp in &h[is..ie] {
                if hp.hist.detect_reset(prev) && !add_c(prev, annos) {
                    return None;
                }
                prev = &hp.hist;
            }
            if right.detect_reset(prev) && !add_c(prev, annos) {
                return None;
            }
            if let Some(c) = corr
                && !self.hist_op(&mut res, &c, false, annos)
            {
                return None;
            }
        }
        if is_rate {
            res.div(diff_secs(self.range_end, self.range_start));
        }
        res.counter_reset_hint = CounterResetHint::GaugeType;
        res.compact();
        Some(res)
    }

    pub(crate) fn instant_rate(
        &self,
        f: &[FPoint],
        h: &[HPoint],
        is_rate: bool,
        annos: &mut Annotations,
    ) -> Option<SampleValue> {
        if f.len() + h.len() < 2 {
            return None;
        }
        let (lf, lh) = (f.last(), h.last());
        let last_h = lh.is_some_and(|b| lf.is_none_or(|a| b.ts > a.ts));
        let pick = |other_ts: Option<i64>,
                    prev_ts: Option<i64>,
                    last_ts: i64,
                    annos: &mut Annotations|
         -> Option<f64> {
            if other_ts.is_some_and(|o| prev_ts.is_none_or(|p| o > p)) {
                warn_float_hist_mix(self.metric_name, self.arg_pos, annos);
                return None;
            }
            let dt = diff_secs(last_ts, prev_ts?);
            (dt != 0.0).then_some(dt)
        };
        if last_h {
            let (last, prev) = (lh?, h.get(h.len().wrapping_sub(2)));
            let dt = pick(lf.map(|p| p.ts), prev.map(|p| p.ts), last.ts, annos)?;
            let prev = prev?;
            let gp = prev.hist.counter_reset_hint == CounterResetHint::GaugeType;
            let gl = last.hist.counter_reset_hint == CounterResetHint::GaugeType;
            if (is_rate && (gp || gl)) || (!is_rate && !(gp && gl)) {
                self.warn_hist_kind(is_rate, annos);
            }
            let mut out = last.hist.clone();
            if !(is_rate && hist_reset_at(prev, last, self.use_st))
                && !self.hist_op(&mut out, &prev.hist, true, annos)
            {
                return None;
            }
            if is_rate {
                out.div(dt);
            }
            out.counter_reset_hint = CounterResetHint::GaugeType;
            out.compact();
            return Some(SampleValue::Histogram(Box::new(out)));
        }
        let (last, prev) = (*lf?, f.get(f.len().wrapping_sub(2)).copied());
        let dt = pick(lh.map(|p| p.ts), prev.map(|p| p.ts), last.ts, annos)?;
        let prev = prev?;
        let rst = is_rate
            && (last.val < prev.val
                || (self.use_st && is_st_reset(prev.st, prev.ts, last.st, last.ts)));
        let v = if rst { last.val } else { last.val - prev.val };
        Some(SampleValue::Float(if is_rate { v / dt } else { v }))
    }

    pub(crate) fn count_events(&self, f: &[FPoint], h: &[HPoint], is_changes: bool) -> Option<f64> {
        if f.is_empty() && h.is_empty() {
            return None;
        }
        let (mut fi, mut hi) = if !self.anchored {
            (0, 0)
        } else {
            let amin = self.range_start.saturating_sub(self.lookback_ms);
            let lf = f.partition_point(|p| p.ts <= self.range_start);
            let lh = h.partition_point(|p| p.ts <= self.range_start);
            if lf >= f.len() && lh >= h.len() {
                return None;
            }
            let af = lf.checked_sub(1).filter(|&i| f[i].ts > amin);
            let ah = lh.checked_sub(1).filter(|&i| h[i].ts > amin);
            match (af, ah) {
                (Some(i), Some(j)) if f[i].ts >= h[j].ts => (i, lh),
                (Some(i), None) => (i, lh),
                (_, Some(j)) => (lf, j),
                (None, None) => (lf, lh),
            }
        };
        let (mut ev, mut pf, mut ph) = (0usize, None::<FPoint>, None::<&HPoint>);
        while fi < f.len() || hi < h.len() {
            if f.get(fi)
                .is_some_and(|fp| h.get(hi).is_none_or(|hp| fp.ts <= hp.ts))
            {
                let c = f[fi];
                if let Some(p) = pf {
                    let hit = if is_changes {
                        c.val != p.val && !(c.val.is_nan() && p.val.is_nan())
                    } else {
                        c.val < p.val || (self.use_st && is_st_reset(p.st, p.ts, c.st, c.ts))
                    };
                    ev += usize::from(hit);
                } else if ph.is_some() {
                    ev += 1;
                }
                (pf, ph, fi) = (Some(c), None, fi + 1);
            } else {
                let c = &h[hi];
                if let Some(p) = ph {
                    ev += usize::from(if is_changes {
                        !c.hist.prom_eq(&p.hist)
                    } else {
                        hist_reset_at(p, c, self.use_st)
                    });
                } else if pf.is_some() {
                    ev += 1;
                }
                (ph, pf, hi) = (Some(c), None, hi + 1);
            }
        }
        Some(ev as f64)
    }
}

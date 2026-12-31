//! Extrapolated/extended/instant rate, resets, changes, and start-timestamp semantics.
use crate::{
    ast::Expr,
    histogram::{CounterResetHint, FloatHistogram},
    value::{Annotations, FPoint, HPoint, Labels, Sample, SampleValue, Series, go_quote_bytes},
};
use anyhow::Result;

pub(crate) fn maybe_warn_not_counter_name(name: &str, pos: usize, annos: &mut Annotations) {
    if name.is_empty()
        || name.ends_with("_total")
        || name.ends_with("_sum")
        || name.ends_with("_count")
        || name.ends_with("_bucket")
    {
        return;
    }
    annos.info_at(
        format!(
            "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {}",
            go_quote_bytes(name.as_bytes())
        ),
        pos,
    );
}

pub(crate) fn maybe_warn_not_counter(arg: &Expr, metric: &Labels, annos: &mut Annotations) {
    let name = metric.get("__name__");
    if name.is_empty()
        || name.ends_with("_total")
        || name.ends_with("_sum")
        || name.ends_with("_count")
        || name.ends_with("_bucket")
    {
        return;
    }
    let mut e = arg;
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    let pos = match e {
        Expr::MatrixSelector(ms) => ms.vector.pos,
        Expr::VectorSelector(vs) => vs.pos,
        Expr::Subquery(_) => 0,
        _ => return,
    };
    maybe_warn_not_counter_name(name, pos, annos);
}

/// Exact port of Prometheus 3.17.0 `isStartTimestampReset` (`promql/functions.go:975-1005`).
#[inline]
pub(crate) fn is_st_reset(prev_st: i64, prev_t: i64, curr_st: i64, curr_t: i64) -> bool {
    if prev_st == curr_st || curr_st == 0 || curr_st >= curr_t {
        return false;
    }
    if curr_st < prev_t {
        return false;
    }
    if curr_st > prev_t {
        return true;
    }
    // curr_st == prev_t: reset for deltas (known previous ST), not for unknown previous ST.
    if prev_st > prev_t {
        return false;
    }
    prev_st != 0 && prev_st != prev_t
}

/// Exact port of Prometheus 3.17.0 `isStartTimestampResetAfter` (`promql/functions.go:1008-1017`).
#[inline]
pub(crate) fn is_st_reset_after(t: i64, st: i64, dp_t: i64) -> bool {
    if st <= t || dp_t <= t {
        return false;
    }
    is_st_reset(t, t, st, dp_t)
}

/// Exact port of Prometheus 3.17.0 `checkStartTimeOverlap` (`promql/functions.go:1028-1030`).
#[inline]
pub(crate) fn check_start_time_overlap(prev_st: i64, prev_t: i64, curr_st: i64) -> bool {
    curr_st != 0 && curr_st < prev_t && curr_st != prev_st
}

#[inline]
fn interpolate_float(p1: FPoint, p2: FPoint, t: i64, is_counter: bool) -> f64 {
    let y1 = if is_counter && p2.val < p1.val {
        0.0
    } else {
        p1.val
    };
    y1 + (p2.val - y1) * ((t - p1.ts) as f64) / ((p2.ts - p1.ts) as f64)
}

/// Exact port of Prometheus 3.17.0 `pickOrInterpolateLeft` (`promql/functions.go:86-154`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn pick_or_interpolate_left(
    floats: &[FPoint],
    first: usize,
    range_start: i64,
    lookback_start: i64,
    smoothed: bool,
    is_counter: bool,
    use_st: bool,
) -> (f64, i64) {
    let st_of = |i: usize| if use_st { floats[i].st } else { 0 };
    let mut first_dp = floats[first];
    let first_st = st_of(first);
    let mut returned_st = if first_st > range_start { 0 } else { first_st };

    if first_dp.ts == range_start {
        return (first_dp.val, first_st);
    }
    if first_dp.ts > range_start {
        if !is_counter {
            return (first_dp.val, returned_st);
        }
        if !is_st_reset_after(lookback_start, first_st, first_dp.ts) {
            return (first_dp.val, returned_st);
        }
        if is_st_reset_after(range_start, first_st, first_dp.ts) {
            return (0.0, returned_st);
        }
        if smoothed {
            let zero_dp = FPoint {
                ts: first_st,
                val: 0.0,
                st: 0,
            };
            return (
                interpolate_float(zero_dp, first_dp, range_start, is_counter),
                returned_st,
            );
        }
        return (0.0, returned_st);
    }

    let mut next_dp = floats[first + 1];
    let next_st = st_of(first + 1);
    if is_counter {
        if is_st_reset_after(range_start, next_st, next_dp.ts) {
            next_dp = FPoint {
                ts: next_st,
                val: 0.0,
                st: 0,
            };
        } else if is_st_reset(first_st, first_dp.ts, next_st, next_dp.ts) {
            first_dp = FPoint {
                ts: next_st,
                val: 0.0,
                st: 0,
            };
            returned_st = next_st;
        }
    }
    if smoothed {
        (
            interpolate_float(first_dp, next_dp, range_start, is_counter),
            returned_st,
        )
    } else {
        (first_dp.val, returned_st)
    }
}

/// Exact port of Prometheus 3.17.0 `pickOrInterpolateRight` (`promql/functions.go:159-232`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn pick_or_interpolate_right(
    floats: &[FPoint],
    last: usize,
    range_end: i64,
    lookback_start: i64,
    smoothed: bool,
    is_counter: bool,
    use_st: bool,
) -> (f64, i64) {
    let st_of = |i: usize| if use_st { floats[i].st } else { 0 };
    let mut last_dp = floats[last];
    let last_st = st_of(last);
    let mut returned_st = if last_st > range_end { 0 } else { last_st };

    if last_dp.ts <= range_end {
        return (last_dp.val, returned_st);
    }
    if last == 0 {
        if !is_counter {
            return (last_dp.val, returned_st);
        }
        if !is_st_reset_after(lookback_start, last_st, last_dp.ts) {
            return (last_dp.val, returned_st);
        }
        if is_st_reset_after(range_end, last_st, last_dp.ts) {
            return (0.0, returned_st);
        }
        if smoothed {
            let zero_dp = FPoint {
                ts: last_st,
                val: 0.0,
                st: 0,
            };
            return (
                interpolate_float(zero_dp, last_dp, range_end, is_counter),
                returned_st,
            );
        }
        return (0.0, returned_st);
    }

    let mut prev_dp = floats[last - 1];
    let prev_st = st_of(last - 1);
    if is_counter {
        if is_st_reset_after(range_end, last_st, last_dp.ts) {
            last_dp = FPoint {
                ts: last_st,
                val: 0.0,
                st: 0,
            };
            returned_st = prev_st;
        } else if is_st_reset(prev_st, prev_dp.ts, last_st, last_dp.ts) {
            prev_dp = FPoint {
                ts: last_st,
                val: 0.0,
                st: 0,
            };
        }
    }
    if smoothed {
        (
            interpolate_float(prev_dp, last_dp, range_end, is_counter),
            returned_st,
        )
    } else {
        (prev_dp.val, returned_st)
    }
}

/// Prometheus 3.17.0 `extrapolatedRate` + `extendedRate` (anchored/smoothed) + ST start timestamps.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_extrapolated_rate(
    matrix: Vec<Series>,
    raw_arg: &Expr,
    ts: i64,
    range_ms: i64,
    range_end: i64,
    lookback_ms: i64,
    is_counter: bool,
    is_rate: bool,
    anchored: bool,
    smoothed: bool,
    use_st: bool,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let range_start = range_end - range_ms;
    let arg_pos = {
        let mut e = raw_arg;
        while let Expr::Paren(inner, _) = e {
            e = inner;
        }
        if matches!(e, Expr::Subquery(_)) {
            0
        } else {
            raw_arg.pos()
        }
    };
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        let metric_name = s.metric.get("__name__").to_owned();
        if !s.floats.is_empty() && !s.histograms.is_empty() {
            annos.warn_at(
                format!(
                    "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                    go_quote_bytes(metric_name.as_bytes())
                ),
                arg_pos,
            );
            continue;
        }
        if !s.floats.is_empty() {
            let val = if anchored || smoothed {
                extended_float_rate(
                    &s.floats,
                    range_start,
                    range_end,
                    lookback_ms,
                    is_counter,
                    is_rate,
                    smoothed,
                    use_st,
                )
            } else {
                standard_float_rate(
                    &s.floats,
                    &metric_name,
                    arg_pos,
                    range_start,
                    range_end,
                    is_counter,
                    is_rate,
                    use_st,
                    annos,
                )
            };
            if let Some(v) = val {
                if is_counter {
                    maybe_warn_not_counter(raw_arg, &s.metric, annos);
                }
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(v),
                });
            }
        } else if !s.histograms.is_empty() {
            let res = if anchored || smoothed {
                extended_histogram_rate(
                    &s.histograms,
                    &metric_name,
                    arg_pos,
                    range_start,
                    range_end,
                    is_counter,
                    is_rate,
                    smoothed,
                    annos,
                )
            } else {
                standard_histogram_rate(
                    &s.histograms,
                    &metric_name,
                    arg_pos,
                    range_start,
                    range_end,
                    is_counter,
                    is_rate,
                    use_st,
                    annos,
                )
            };
            if let Some(h) = res {
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Histogram(Box::new(h)),
                });
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn standard_float_rate(
    floats: &[FPoint],
    metric_name: &str,
    arg_pos: usize,
    range_start: i64,
    range_end: i64,
    is_counter: bool,
    is_rate: bool,
    use_st: bool,
    annos: &mut Annotations,
) -> Option<f64> {
    if floats.is_empty() {
        return None;
    }
    let first = floats[0];
    let last = *floats.last().unwrap();
    let num_samples_minus_one = floats.len() - 1;

    let mut result_value = last.val - first.val;
    if is_counter {
        let mut overlap_detected = false;
        for i in 0..num_samples_minus_one {
            let prev = floats[i];
            let curr = floats[i + 1];
            if use_st && !overlap_detected && check_start_time_overlap(prev.st, prev.ts, curr.st) {
                annos.add_start_time_overlap(metric_name, arg_pos);
                overlap_detected = true;
            }
            if curr.val < prev.val || (use_st && is_st_reset(prev.st, prev.ts, curr.st, curr.ts)) {
                result_value += prev.val;
            }
        }
    }

    let mut duration_to_start = ((first.ts - range_start) as f64) / 1000.0;
    let mut duration_to_end = ((range_end - last.ts) as f64) / 1000.0;
    let mut sampled_interval = ((last.ts - first.ts) as f64) / 1000.0;
    let average_duration_between_samples = if num_samples_minus_one > 0 {
        sampled_interval / (num_samples_minus_one as f64)
    } else {
        0.0
    };
    let extrapolation_threshold = average_duration_between_samples * 1.1;

    if is_counter && use_st && first.st != 0 && first.st > range_start && first.st < first.ts {
        duration_to_start = 0.0;
        sampled_interval = ((last.ts - first.st) as f64) / 1000.0;
        result_value += first.val;
    } else if num_samples_minus_one == 0 {
        return None;
    } else {
        if duration_to_start >= extrapolation_threshold {
            duration_to_start = average_duration_between_samples / 2.0;
        }
        if is_counter && result_value > 0.0 && first.val >= 0.0 {
            let duration_to_zero = sampled_interval * (first.val / result_value);
            if duration_to_zero < duration_to_start {
                duration_to_start = duration_to_zero;
            }
        }
    }

    if duration_to_end >= extrapolation_threshold {
        duration_to_end = average_duration_between_samples / 2.0;
    }

    let mut factor = if sampled_interval == 0.0 {
        1.0
    } else {
        (sampled_interval + duration_to_start + duration_to_end) / sampled_interval
    };
    if is_rate {
        factor /= ((range_end - range_start) as f64) / 1000.0;
    }
    result_value *= factor;
    Some(result_value)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn extended_float_rate(
    f: &[FPoint],
    range_start: i64,
    range_end: i64,
    lookback_ms: i64,
    is_counter: bool,
    is_rate: bool,
    smoothed: bool,
    use_st: bool,
) -> Option<f64> {
    if f.is_empty() {
        return None;
    }
    let lookback_start = range_start.saturating_sub(lookback_ms);
    let st_of = |i: usize| if use_st { f[i].st } else { 0 };

    let mut last_idx = f.len() - 1;
    let mut first_idx = f.partition_point(|p| p.ts <= range_start).saturating_sub(1);
    if smoothed {
        last_idx = f.partition_point(|p| p.ts < range_end).min(f.len() - 1);
    }
    if f[last_idx].ts <= range_start {
        return None;
    }
    if smoothed && f[first_idx].ts > range_end {
        let fst = st_of(first_idx);
        if !is_counter
            || !is_st_reset_after(lookback_start, fst, f[first_idx].ts)
            || is_st_reset_after(range_end, fst, f[first_idx].ts)
        {
            return None;
        }
    }

    let (left, left_st) = pick_or_interpolate_left(
        f,
        first_idx,
        range_start,
        lookback_start,
        smoothed,
        is_counter,
        use_st,
    );
    let (right, right_st) = pick_or_interpolate_right(
        f,
        last_idx,
        range_end,
        lookback_start,
        smoothed,
        is_counter,
        use_st,
    );

    let mut result = right - left;
    if is_counter {
        if f[first_idx].ts <= range_start {
            first_idx += 1;
        }
        let end_excl = if f[last_idx].ts >= range_end {
            last_idx
        } else {
            last_idx + 1
        };
        let mut prev_v = left;
        let mut prev_t = range_start;
        let mut prev_st = left_st;
        if first_idx < end_excl {
            for (i, &cur) in f.iter().enumerate().take(end_excl).skip(first_idx) {
                let cur_st = st_of(i);
                if cur.val < prev_v || is_st_reset(prev_st, prev_t, cur_st, cur.ts) {
                    result += prev_v;
                }
                prev_v = cur.val;
                prev_t = cur.ts;
                prev_st = cur_st;
            }
        }
        if right < prev_v || is_st_reset(prev_st, prev_t, right_st, range_end) {
            result += prev_v;
        }
    }
    if is_rate {
        result /= ((range_end - range_start) as f64) / 1000.0;
    }
    Some(result)
}

pub fn interpolate_histograms(
    h1: &FloatHistogram,
    t1: i64,
    h2: &FloatHistogram,
    t2: i64,
    t: i64,
    is_counter: bool,
) -> Result<FloatHistogram> {
    if t == t1 {
        return Ok(h1.clone());
    }
    if t == t2 {
        return Ok(h2.clone());
    }
    let fraction = ((t - t1) as f64) / ((t2 - t1) as f64);
    if is_counter && h2.detect_reset(h1) {
        let mut res = h2.clone();
        res.mul(fraction);
        return Ok(res);
    }
    let mut res = h2.clone();
    res.sub(h1)?;
    res.mul(fraction);
    res.add(h1)?;
    Ok(res)
}

#[allow(clippy::too_many_arguments)]
fn extended_histogram_rate(
    h: &[HPoint],
    metric_name: &str,
    arg_pos: usize,
    range_start: i64,
    range_end: i64,
    is_counter: bool,
    is_rate: bool,
    smoothed: bool,
    annos: &mut Annotations,
) -> Option<FloatHistogram> {
    if h.is_empty() {
        return None;
    }
    let first_idx = h.partition_point(|p| p.ts <= range_start).saturating_sub(1);
    let last_idx = if smoothed {
        h.partition_point(|p| p.ts < range_end).min(h.len() - 1)
    } else {
        h.len() - 1
    };
    if h[last_idx].ts <= range_start {
        return None;
    }
    if smoothed && h[first_idx].ts > range_end {
        return None;
    }
    let slice = &h[first_idx..=last_idx];
    let first_custom = slice[0].hist.is_custom();
    if slice.iter().any(|hp| hp.hist.is_custom() != first_custom) {
        annos.warn_at(
            format!(
                "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                go_quote_bytes(metric_name.as_bytes())
            ),
            arg_pos,
        );
        return None;
    }
    if is_counter
        && slice
            .iter()
            .any(|hp| hp.hist.counter_reset_hint == CounterResetHint::GaugeType)
    {
        annos.warn_at(
            format!(
                "PromQL warning: this native histogram metric is not a counter: {}",
                go_quote_bytes(metric_name.as_bytes())
            ),
            arg_pos,
        );
    }
    if !is_counter
        && slice
            .iter()
            .any(|hp| hp.hist.counter_reset_hint != CounterResetHint::GaugeType)
    {
        annos.warn_at(
            format!(
                "PromQL warning: this native histogram metric is not a gauge: {}",
                go_quote_bytes(metric_name.as_bytes())
            ),
            arg_pos,
        );
    }
    let left = if smoothed && h[first_idx].ts < range_start {
        interpolate_histograms(
            &h[first_idx].hist,
            h[first_idx].ts,
            &h[first_idx + 1].hist,
            h[first_idx + 1].ts,
            range_start,
            is_counter,
        )
        .ok()?
    } else {
        h[first_idx].hist.clone()
    };
    let right = if smoothed && last_idx > 0 && h[last_idx].ts > range_end {
        interpolate_histograms(
            &h[last_idx - 1].hist,
            h[last_idx - 1].ts,
            &h[last_idx].hist,
            h[last_idx].ts,
            range_end,
            is_counter,
        )
        .ok()?
    } else {
        h[last_idx].hist.clone()
    };
    let mut result = right.clone();
    match result.sub(&left) {
        Ok((reconciled, _)) => {
            if reconciled {
                annos.info_at(
                    "PromQL info: mismatched custom buckets were reconciled during subtraction",
                    arg_pos,
                );
            }
        }
        Err(_) => return None,
    }
    if is_counter {
        let mut inner_start = first_idx;
        if h[inner_start].ts <= range_start {
            inner_start += 1;
        }
        let inner_end = if h[last_idx].ts >= range_end {
            last_idx
        } else {
            last_idx + 1
        };
        let mut prev: &FloatHistogram = &left;
        let mut correction: Option<FloatHistogram> = None;
        for hp in &h[inner_start..inner_end] {
            if hp.hist.detect_reset(prev) {
                match &mut correction {
                    Some(c) => {
                        if !add_histogram_with_annos(c, prev, metric_name, arg_pos, annos) {
                            return None;
                        }
                    }
                    None => correction = Some(prev.clone()),
                }
            }
            prev = &hp.hist;
        }
        if right.detect_reset(prev) {
            match &mut correction {
                Some(c) => {
                    if !add_histogram_with_annos(c, prev, metric_name, arg_pos, annos) {
                        return None;
                    }
                }
                None => correction = Some(prev.clone()),
            }
        }
        if let Some(corr) = correction
            && !add_histogram_with_annos(&mut result, &corr, metric_name, arg_pos, annos)
        {
            return None;
        }
    }
    if is_rate {
        result.div(((range_end - range_start) as f64) / 1000.0);
    }
    result.counter_reset_hint = CounterResetHint::GaugeType;
    result.compact();
    Some(result)
}

fn add_histogram_with_annos(
    dst: &mut FloatHistogram,
    rhs: &FloatHistogram,
    metric_name: &str,
    arg_pos: usize,
    annos: &mut Annotations,
) -> bool {
    match dst.add(rhs) {
        Ok((reconciled, _)) => {
            if reconciled {
                annos.info_at(
                    "PromQL info: mismatched custom buckets were reconciled during addition",
                    arg_pos,
                );
            }
            true
        }
        Err(_) => {
            annos.warn_at(
                format!(
                    "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                    go_quote_bytes(metric_name.as_bytes())
                ),
                arg_pos,
            );
            false
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn standard_histogram_rate(
    histograms: &[HPoint],
    metric_name: &str,
    arg_pos: usize,
    range_start: i64,
    range_end: i64,
    is_counter: bool,
    is_rate: bool,
    use_st: bool,
    annos: &mut Annotations,
) -> Option<FloatHistogram> {
    if histograms.is_empty() {
        return None;
    }
    let first = &histograms[0];
    let last = histograms.last().unwrap();
    let num_samples_minus_one = histograms.len() - 1;
    let mut acc = if num_samples_minus_one == 0 {
        if is_counter && use_st && first.st != 0 && first.st > range_start && first.st < first.ts {
            if first.hist.counter_reset_hint == CounterResetHint::GaugeType {
                annos.warn_at(
                    format!(
                        "PromQL warning: this native histogram metric is not a counter: {}",
                        go_quote_bytes(metric_name.as_bytes())
                    ),
                    arg_pos,
                );
            }
            first.hist.clone()
        } else {
            return None;
        }
    } else {
        if is_counter {
            if histograms
                .iter()
                .any(|hp| hp.hist.counter_reset_hint == CounterResetHint::GaugeType)
            {
                annos.warn_at(
                    format!(
                        "PromQL warning: this native histogram metric is not a counter: {}",
                        go_quote_bytes(metric_name.as_bytes())
                    ),
                    arg_pos,
                );
            }
        } else if first.hist.counter_reset_hint != CounterResetHint::GaugeType
            || last.hist.counter_reset_hint != CounterResetHint::GaugeType
        {
            annos.warn_at(
                format!(
                    "PromQL warning: this native histogram metric is not a gauge: {}",
                    go_quote_bytes(metric_name.as_bytes())
                ),
                arg_pos,
            );
        }
        let reset_at_first = is_counter
            && (histograms[1].hist.detect_reset(&first.hist)
                || (use_st && is_st_reset(first.st, first.ts, histograms[1].st, histograms[1].ts)));
        let custom_ref = if reset_at_first {
            histograms[1].hist.is_custom()
        } else {
            first.hist.is_custom()
        };
        if last.hist.is_custom() != custom_ref
            || (is_counter
                && histograms[1..num_samples_minus_one]
                    .iter()
                    .any(|hp| hp.hist.is_custom() != custom_ref))
        {
            annos.warn_at(
                format!(
                    "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                    go_quote_bytes(metric_name.as_bytes())
                ),
                arg_pos,
            );
            return None;
        }
        let mut h = last.hist.clone();
        if !reset_at_first {
            match h.sub(&first.hist) {
                Ok((reconciled, _)) => {
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during subtraction",
                            arg_pos,
                        );
                    }
                }
                Err(_) => {
                    annos.warn_at(
                        format!(
                            "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                            go_quote_bytes(metric_name.as_bytes())
                        ),
                        arg_pos,
                    );
                    return None;
                }
            }
        }
        if is_counter {
            let mut overlap_detected = false;
            if use_st && check_start_time_overlap(first.st, first.ts, histograms[1].st) {
                annos.add_start_time_overlap(metric_name, arg_pos);
                overlap_detected = true;
            }
            let start_i = if reset_at_first { 1 } else { 0 };
            for i in start_i..num_samples_minus_one {
                if use_st
                    && !overlap_detected
                    && check_start_time_overlap(
                        histograms[i].st,
                        histograms[i].ts,
                        histograms[i + 1].st,
                    )
                {
                    annos.add_start_time_overlap(metric_name, arg_pos);
                    overlap_detected = true;
                }
                if (histograms[i + 1].hist.detect_reset(&histograms[i].hist)
                    || (use_st
                        && is_st_reset(
                            histograms[i].st,
                            histograms[i].ts,
                            histograms[i + 1].st,
                            histograms[i + 1].ts,
                        )))
                    && !add_histogram_with_annos(
                        &mut h,
                        &histograms[i].hist,
                        metric_name,
                        arg_pos,
                        annos,
                    )
                {
                    return None;
                }
            }
        }
        h
    };
    let mut sampled_interval = ((last.ts - first.ts) as f64) / 1000.0;
    let avg_dur = if num_samples_minus_one > 0 {
        sampled_interval / (num_samples_minus_one as f64)
    } else {
        0.0
    };
    let mut dur_to_start = ((first.ts - range_start) as f64) / 1000.0;
    let mut dur_to_end = ((range_end - last.ts) as f64) / 1000.0;
    let threshold = avg_dur * 1.1;
    if is_counter && use_st && first.st != 0 && first.st > range_start && first.st < first.ts {
        dur_to_start = 0.0;
        sampled_interval = ((last.ts - first.st) as f64) / 1000.0;
        if num_samples_minus_one > 0
            && !add_histogram_with_annos(&mut acc, &first.hist, metric_name, arg_pos, annos)
        {
            return None;
        }
    } else {
        if dur_to_start >= threshold {
            dur_to_start = avg_dur / 2.0;
        }
        if is_counter && acc.count > 0.0 && first.hist.count >= 0.0 {
            let d0 = sampled_interval * (first.hist.count / acc.count);
            if d0 < dur_to_start {
                dur_to_start = d0;
            }
        }
    }
    if dur_to_end >= threshold {
        dur_to_end = avg_dur / 2.0;
    }
    let mut factor = if sampled_interval == 0.0 {
        1.0
    } else {
        (sampled_interval + dur_to_start + dur_to_end) / sampled_interval
    };
    if is_rate {
        factor /= ((range_end - range_start) as f64) / 1000.0;
    }
    acc.mul(factor);
    acc.counter_reset_hint = CounterResetHint::GaugeType;
    Some(acc)
}

pub(crate) fn eval_instant_rate(
    matrix: Vec<Series>,
    raw_arg: &Expr,
    ts: i64,
    is_rate: bool,
    use_st: bool,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let arg_pos = raw_arg.pos();
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        let metric_name = s.metric.get("__name__").to_owned();
        let f_len = s.floats.len();
        let h_len = s.histograms.len();
        if f_len + h_len < 2 {
            continue;
        }
        let last_f = s.floats.last();
        let last_h = s.histograms.last();
        let last_is_hist = match (last_f, last_h) {
            (Some(f), Some(h)) => h.ts > f.ts,
            (None, Some(_)) => true,
            _ => false,
        };
        if last_is_hist {
            let last = &s.histograms[h_len - 1];
            let prev_h = (h_len >= 2).then(|| &s.histograms[h_len - 2]);
            if let Some(lf) = last_f
                && prev_h.is_none_or(|ph| lf.ts > ph.ts)
            {
                annos.warn_at(
                    format!(
                        "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                        go_quote_bytes(metric_name.as_bytes())
                    ),
                    arg_pos,
                );
                continue;
            }
            let Some(prev) = prev_h else { continue };
            let sampled_interval = last.ts - prev.ts;
            if sampled_interval == 0 {
                continue;
            }
            if is_rate {
                if prev.hist.counter_reset_hint == CounterResetHint::GaugeType
                    || last.hist.counter_reset_hint == CounterResetHint::GaugeType
                {
                    annos.warn_at(
                        format!(
                            "PromQL warning: this native histogram metric is not a counter: {}",
                            go_quote_bytes(metric_name.as_bytes())
                        ),
                        arg_pos,
                    );
                }
            } else if prev.hist.counter_reset_hint != CounterResetHint::GaugeType
                || last.hist.counter_reset_hint != CounterResetHint::GaugeType
            {
                annos.warn_at(
                    format!(
                        "PromQL warning: this native histogram metric is not a gauge: {}",
                        go_quote_bytes(metric_name.as_bytes())
                    ),
                    arg_pos,
                );
            }
            let mut h = last.hist.clone();
            let is_reset = is_rate
                && (last.hist.detect_reset(&prev.hist)
                    || (use_st && is_st_reset(prev.st, prev.ts, last.st, last.ts)));
            if !is_reset {
                match h.sub(&prev.hist) {
                    Ok((reconciled, _)) => {
                        if reconciled {
                            annos.info_at(
                                "PromQL info: mismatched custom buckets were reconciled during subtraction",
                                arg_pos,
                            );
                        }
                    }
                    Err(_) => {
                        annos.warn_at(
                            format!(
                                "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                                go_quote_bytes(metric_name.as_bytes())
                            ),
                            arg_pos,
                        );
                        continue;
                    }
                }
            }
            if is_rate {
                let dt = (sampled_interval as f64) / 1000.0;
                h.div(dt);
            }
            h.counter_reset_hint = CounterResetHint::GaugeType;
            h.compact();
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Histogram(Box::new(h)),
            });
        } else {
            let last = s.floats[f_len - 1];
            let prev_f = (f_len >= 2).then(|| s.floats[f_len - 2]);
            if let Some(lh) = last_h
                && prev_f.is_none_or(|pf| lh.ts > pf.ts)
            {
                annos.warn_at(
                    format!(
                        "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                        go_quote_bytes(metric_name.as_bytes())
                    ),
                    arg_pos,
                );
                continue;
            }
            let Some(prev) = prev_f else { continue };
            let sampled_interval = last.ts - prev.ts;
            if sampled_interval == 0 {
                continue;
            }
            let mut v = if is_rate
                && (last.val < prev.val
                    || (use_st && is_st_reset(prev.st, prev.ts, last.st, last.ts)))
            {
                last.val
            } else {
                last.val - prev.val
            };
            if is_rate {
                let dt = (sampled_interval as f64) / 1000.0;
                v /= dt;
            }
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(v),
            });
        }
    }
    out
}

pub(crate) fn eval_resets(
    matrix: Vec<Series>,
    ts: i64,
    range_start: i64,
    lookback_ms: i64,
    anchored: bool,
    use_st: bool,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if s.is_empty() {
            continue;
        }
        let Some((fi, hi)) = pick_first_sample_indices(&s, range_start, lookback_ms, anchored)
        else {
            continue;
        };
        let resets = count_resets_series(&s, fi, hi, use_st);
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(resets as f64),
        });
    }
    out
}

pub(crate) fn eval_changes(
    matrix: Vec<Series>,
    ts: i64,
    range_start: i64,
    lookback_ms: i64,
    anchored: bool,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if s.is_empty() {
            continue;
        }
        let Some((fi, hi)) = pick_first_sample_indices(&s, range_start, lookback_ms, anchored)
        else {
            continue;
        };
        let changes = count_changes_series(&s, fi, hi);
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(changes as f64),
        });
    }
    out
}

pub(crate) fn pick_first_float_index(
    floats: &[FPoint],
    range_start: i64,
    lookback_ms: i64,
    anchored: bool,
) -> Option<usize> {
    if floats.is_empty() {
        return None;
    }
    if !anchored {
        return Some(0);
    }
    let anchor_min = range_start.saturating_sub(lookback_ms);
    let after = floats.partition_point(|p| p.ts <= range_start);
    if after >= floats.len() {
        return None;
    }
    if after > 0 && floats[after - 1].ts > anchor_min {
        Some(after - 1)
    } else {
        Some(after)
    }
}

fn pick_first_sample_indices(
    s: &Series,
    range_start: i64,
    lookback_ms: i64,
    anchored: bool,
) -> Option<(usize, usize)> {
    if !anchored {
        return Some((0, 0));
    }
    let anchor_min = range_start.saturating_sub(lookback_ms);
    let last_f = s.floats.partition_point(|p| p.ts <= range_start) as isize - 1;
    let last_h = s.histograms.partition_point(|p| p.ts <= range_start) as isize - 1;
    if (last_f + 1) as usize >= s.floats.len() && (last_h + 1) as usize >= s.histograms.len() {
        return None;
    }
    let valid_f = last_f >= 0 && s.floats[last_f as usize].ts > anchor_min;
    let valid_h = last_h >= 0 && s.histograms[last_h as usize].ts > anchor_min;
    if !valid_f && !valid_h {
        Some(((last_f + 1) as usize, (last_h + 1) as usize))
    } else if !valid_h
        || (valid_f && s.floats[last_f as usize].ts >= s.histograms[last_h as usize].ts)
    {
        Some((last_f as usize, (last_h + 1) as usize))
    } else {
        Some(((last_f + 1) as usize, last_h as usize))
    }
}

fn count_resets_series(s: &Series, mut fi: usize, mut hi: usize, use_st: bool) -> usize {
    if s.histograms.is_empty()
        && !use_st
        && s.floats.len().saturating_sub(fi) >= 24
        && zm_core::kernel::enabled()
    {
        let bits: Vec<u64> = s.floats[fi..].iter().map(|p| p.val.to_bits()).collect();
        let mut out = Vec::new();
        zm_core::kernel::steps::events(&bits, false, &mut out);
        return out.len();
    }
    let mut resets = 0usize;
    let mut prev_float: Option<(f64, i64, i64)> = None;
    let mut prev_hist: Option<(&FloatHistogram, i64, i64)> = None;
    while fi < s.floats.len() || hi < s.histograms.len() {
        let take_float = match (s.floats.get(fi), s.histograms.get(hi)) {
            (Some(f), Some(h)) => f.ts <= h.ts,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_float {
            let cur = s.floats[fi];
            if let Some((pv, pt, pst)) = prev_float {
                if cur.val < pv || (use_st && is_st_reset(pst, pt, cur.st, cur.ts)) {
                    resets += 1;
                }
            } else if prev_hist.is_some() {
                resets += 1;
            }
            prev_float = Some((cur.val, cur.ts, cur.st));
            prev_hist = None;
            fi += 1;
        } else {
            let cur = &s.histograms[hi];
            if let Some((ph, pt, pst)) = prev_hist {
                if cur.hist.detect_reset(ph) || (use_st && is_st_reset(pst, pt, cur.st, cur.ts)) {
                    resets += 1;
                }
            } else if prev_float.is_some() {
                resets += 1;
            }
            prev_hist = Some((&cur.hist, cur.ts, cur.st));
            prev_float = None;
            hi += 1;
        }
    }
    resets
}

fn count_changes_series(s: &Series, mut fi: usize, mut hi: usize) -> usize {
    if s.histograms.is_empty()
        && s.floats.len().saturating_sub(fi) >= 24
        && zm_core::kernel::enabled()
    {
        let mut has_nan = false;
        let bits: Vec<u64> = s.floats[fi..]
            .iter()
            .map(|p| {
                if p.val.is_nan() {
                    has_nan = true;
                }
                p.val.to_bits()
            })
            .collect();
        if !has_nan {
            let mut out = Vec::new();
            zm_core::kernel::steps::events(&bits, true, &mut out);
            return out.len();
        }
    }
    let mut changes = 0usize;
    let mut prev_float: Option<f64> = None;
    let mut prev_hist: Option<&FloatHistogram> = None;
    while fi < s.floats.len() || hi < s.histograms.len() {
        let take_float = match (s.floats.get(fi), s.histograms.get(hi)) {
            (Some(f), Some(h)) => f.ts <= h.ts,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_float {
            let cur = s.floats[fi].val;
            if let Some(p) = prev_float {
                if cur != p && !(cur.is_nan() && p.is_nan()) {
                    changes += 1;
                }
            } else if prev_hist.is_some() {
                changes += 1;
            }
            prev_float = Some(cur);
            prev_hist = None;
            fi += 1;
        } else {
            let cur = &s.histograms[hi].hist;
            if let Some(p) = prev_hist {
                if !cur.prom_eq(p) {
                    changes += 1;
                }
            } else if prev_float.is_some() {
                changes += 1;
            }
            prev_hist = Some(cur);
            prev_float = None;
            hi += 1;
        }
    }
    changes
}

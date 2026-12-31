//! Vector/matrix selector evaluation, anchored/smoothed window slicing, and matrix labelset merging.
use super::{EvalError, Evaluator, count_samples_after};
use crate::{
    ast::{MatrixSelector, VectorSelector},
    functions::{interpolate_histograms, pick_or_interpolate_left, pick_or_interpolate_right},
    histogram::CounterResetHint,
    value::{
        EvalValue, FPoint, HPoint, Labels, Sample, SampleValue, Series, go_quote_bytes,
        is_stale_nan,
    },
};
use hashbrown::HashMap;

/// Compute `[lo, hi)` slice bounds for a sorted point slice under standard `(range_start, eval_ts]`,
/// `anchored`, or `smoothed` modifiers, enforcing both `anchor_min = range_start - lookback_ms`
/// and `smooth_max = eval_ts + lookback_ms`.
pub(super) fn matrix_window_bounds<T>(
    slice: &[T],
    ts_of: impl Fn(&T) -> i64,
    range_start: i64,
    eval_ts: i64,
    lookback_ms: i64,
    anchored: bool,
    smoothed: bool,
) -> (usize, usize) {
    if anchored || smoothed {
        let anchor_min = range_start.saturating_sub(lookback_ms);
        let min_idx = slice.partition_point(|p| ts_of(p) <= anchor_min);
        let first = slice
            .partition_point(|p| ts_of(p) <= range_start)
            .saturating_sub(1)
            .max(min_idx);
        let last = if smoothed {
            let smooth_max = eval_ts.saturating_add(lookback_ms);
            let max_idx = slice.partition_point(|p| ts_of(p) <= smooth_max);
            let pos = slice.partition_point(|p| ts_of(p) < eval_ts);
            (pos + 1).min(max_idx)
        } else {
            slice.partition_point(|p| ts_of(p) <= eval_ts)
        };
        (first.min(last), last)
    } else {
        // Left-open interval (range_start, eval_ts].
        let first = slice.partition_point(|p| ts_of(p) <= range_start);
        let last = slice.partition_point(|p| ts_of(p) <= eval_ts);
        (first, last)
    }
}

/// Exact port of Prometheus 3.17.0 `mergeSeriesWithSameLabelset` (`promql/engine.go:5266-5338`).
/// Merges series in a range matrix sharing the same labelset across non-overlapping timestamps,
/// and returns an error only if two samples for the same labelset share a timestamp.
pub(super) fn merge_matrix_same_labelset(mat: Vec<Series>) -> Result<Vec<Series>, EvalError> {
    if mat.len() <= 1 {
        return Ok(mat);
    }
    let mut has_dup = false;
    {
        let mut seen: HashMap<&Labels, ()> = HashMap::with_capacity(mat.len());
        for s in &mat {
            if seen.insert(&s.metric, ()).is_some() {
                has_dup = true;
                break;
            }
        }
    }
    if !has_dup {
        return Ok(mat);
    }

    let mut groups: HashMap<Labels, usize> = HashMap::with_capacity(mat.len());
    let mut merged: Vec<Series> = Vec::with_capacity(mat.len());
    let mut touched: Vec<bool> = Vec::with_capacity(mat.len());
    for s in mat {
        if let Some(&idx) = groups.get(&s.metric) {
            merged[idx].floats.extend(s.floats);
            merged[idx].histograms.extend(s.histograms);
            touched[idx] = true;
        } else {
            let idx = merged.len();
            groups.insert(s.metric.clone(), idx);
            merged.push(s);
            touched.push(false);
        }
    }

    for (idx, s) in merged.iter_mut().enumerate() {
        if !touched[idx] {
            continue;
        }
        s.floats.sort_by_key(|p| p.ts);
        s.histograms.sort_by_key(|p| p.ts);
        for w in s.floats.windows(2) {
            if w[0].ts == w[1].ts {
                return Err(EvalError::Execution(
                    "vector cannot contain metrics with the same labelset".into(),
                ));
            }
        }
        for w in s.histograms.windows(2) {
            if w[0].ts == w[1].ts {
                return Err(EvalError::Execution(
                    "vector cannot contain metrics with the same labelset".into(),
                ));
            }
        }
        let (mut fi, mut hi) = (0usize, 0usize);
        while fi < s.floats.len() && hi < s.histograms.len() {
            match s.floats[fi].ts.cmp(&s.histograms[hi].ts) {
                std::cmp::Ordering::Equal => {
                    return Err(EvalError::Execution(
                        "vector cannot contain metrics with the same labelset".into(),
                    ));
                }
                std::cmp::Ordering::Less => fi += 1,
                std::cmp::Ordering::Greater => hi += 1,
            }
        }
    }
    Ok(merged)
}

/// Extend a top-level `MatrixSelector` with `anchored` or `smoothed` modifier for instant queries.
/// Matches Prometheus `engine.go:3817-3836` + `extendFloats` (`engine.go:5962-6006`).
pub(super) fn extend_direct_matrix(
    mat: &mut Vec<Series>,
    mint: i64,
    maxt: i64,
    lookback_ms: i64,
    smoothed: bool,
    use_st: bool,
) -> Result<(), EvalError> {
    let lookback_start = mint.saturating_sub(lookback_ms);
    for s in mat.iter_mut() {
        if !s.histograms.is_empty() {
            return Err(EvalError::Execution(if smoothed {
                "smoothed modifier is not supported with histograms".into()
            } else {
                "anchored modifier is not supported with histograms".into()
            }));
        }
        if !s.floats.is_empty() {
            let f = &s.floats;
            let last_idx = if smoothed {
                f.partition_point(|p| p.ts < maxt).min(f.len() - 1)
            } else {
                f.len() - 1
            };
            let first_idx = f.partition_point(|p| p.ts <= mint).saturating_sub(1);
            if f[last_idx].ts <= mint {
                s.floats.clear();
            } else {
                let (left, _) = pick_or_interpolate_left(
                    f,
                    first_idx,
                    mint,
                    lookback_start,
                    smoothed,
                    false,
                    use_st,
                );
                let (right, _) = pick_or_interpolate_right(
                    f,
                    last_idx,
                    maxt,
                    lookback_start,
                    smoothed,
                    false,
                    use_st,
                );
                let mut lo = first_idx;
                if f[lo].ts <= mint {
                    lo += 1;
                }
                let mut hi = last_idx;
                let has_inner = if f[hi].ts >= maxt {
                    if hi == 0 {
                        false
                    } else {
                        hi -= 1;
                        lo <= hi
                    }
                } else {
                    lo <= hi
                };
                let mut out = Vec::with_capacity(if has_inner { hi - lo + 3 } else { 2 });
                out.push(FPoint {
                    ts: mint,
                    val: left,
                    st: 0,
                });
                if has_inner {
                    out.extend_from_slice(&f[lo..=hi]);
                }
                out.push(FPoint {
                    ts: maxt,
                    val: right,
                    st: 0,
                });
                s.floats = out;
            }
        }
    }
    mat.retain(|s| !s.floats.is_empty() || !s.histograms.is_empty());
    Ok(())
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_vector_selector(
        &mut self,
        vs: &VectorSelector,
        ts: i64,
    ) -> Result<EvalValue, EvalError> {
        let eval_ts = self
            .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
            .saturating_sub(vs.offset_ms);
        let lo = eval_ts.saturating_sub(self.lookback_ms);
        let key = vs as *const VectorSelector as usize;
        let series = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
        let mut out = Vec::new();
        for s in series {
            if vs.smoothed {
                let hi_lb = eval_ts.saturating_add(self.lookback_ms);
                let f_in_win: Vec<FPoint> = s
                    .floats
                    .iter()
                    .copied()
                    .filter(|p| p.ts > lo && p.ts <= hi_lb && !is_stale_nan(p.val))
                    .collect();
                let h_in_win: Vec<&HPoint> = s
                    .histograms
                    .iter()
                    .filter(|p| p.ts > lo && p.ts <= hi_lb && !p.hist.is_stale())
                    .collect();
                if !f_in_win.is_empty() && !h_in_win.is_empty() {
                    let mname = s.metric.get("__name__");
                    self.annos.warn_at(
                        format!(
                            "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                            go_quote_bytes(mname.as_bytes())
                        ),
                        vs.pos,
                    );
                    continue;
                }
                if !h_in_win.is_empty() {
                    let i = h_in_win.partition_point(|p| p.ts < eval_ts);
                    if i < h_in_win.len() && h_in_win[i].ts == eval_ts {
                        self.total_queryable += h_in_win[i].hist.sample_size();
                        self.samples_read += h_in_win[i].hist.sample_size();
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: eval_ts,
                            value: SampleValue::Histogram(Box::new(h_in_win[i].hist.clone())),
                        });
                    } else if i > 0 && i < h_in_win.len() {
                        let prev = h_in_win[i - 1];
                        let next = h_in_win[i];
                        if prev.hist.is_custom() != next.hist.is_custom() {
                            let mname = s.metric.get("__name__");
                            self.annos.warn_at(
                                format!(
                                    "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                                    go_quote_bytes(mname.as_bytes())
                                ),
                                vs.pos,
                            );
                            continue;
                        }
                        let is_counter = prev.hist.counter_reset_hint
                            != CounterResetHint::GaugeType
                            || next.hist.counter_reset_hint != CounterResetHint::GaugeType;
                        if let Ok(mut h) = interpolate_histograms(
                            &prev.hist, prev.ts, &next.hist, next.ts, eval_ts, is_counter,
                        ) {
                            h.counter_reset_hint = CounterResetHint::Unknown;
                            self.total_queryable += h.sample_size();
                            self.samples_read += h.sample_size();
                            out.push(Sample {
                                metric: s.metric.clone(),
                                ts,
                                sample_ts: eval_ts,
                                value: SampleValue::Histogram(Box::new(h)),
                            });
                        }
                    } else if i > 0 {
                        let mut h = h_in_win[i - 1].hist.clone();
                        h.counter_reset_hint = CounterResetHint::Unknown;
                        self.total_queryable += h.sample_size();
                        self.samples_read += h.sample_size();
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: eval_ts,
                            value: SampleValue::Histogram(Box::new(h)),
                        });
                    }
                    continue;
                }
                if !f_in_win.is_empty() {
                    let i = f_in_win.partition_point(|p| p.ts < eval_ts);
                    let val_opt = if i < f_in_win.len() && f_in_win[i].ts == eval_ts {
                        Some(f_in_win[i].val)
                    } else if i > 0 && i < f_in_win.len() {
                        let p1 = f_in_win[i - 1];
                        let p2 = f_in_win[i];
                        Some(
                            p1.val
                                + (p2.val - p1.val) * ((eval_ts - p1.ts) as f64)
                                    / ((p2.ts - p1.ts) as f64),
                        )
                    } else if i > 0 {
                        Some(f_in_win[i - 1].val)
                    } else {
                        None
                    };
                    if let Some(val) = val_opt {
                        self.total_queryable += 1;
                        self.samples_read += 1;
                        self.peak_samples = self.peak_samples.max(out.len() + 1);
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: eval_ts,
                            value: SampleValue::Float(val),
                        });
                    }
                }
                continue;
            }

            // Standard vector selector: latest sample in (lo, eval_ts] across floats & histograms.
            let f_idx = s.floats.partition_point(|p| p.ts <= eval_ts);
            let f_cand = (f_idx > 0)
                .then(|| s.floats[f_idx - 1])
                .filter(|p| p.ts > lo);
            let h_idx = s.histograms.partition_point(|p| p.ts <= eval_ts);
            let h_cand = (h_idx > 0)
                .then(|| &s.histograms[h_idx - 1])
                .filter(|p| p.ts > lo);
            match (f_cand, h_cand) {
                (Some(fp), Some(hp)) => {
                    if fp.ts >= hp.ts {
                        if !is_stale_nan(fp.val) {
                            self.total_queryable += 1;
                            self.samples_read += 1;
                            out.push(Sample {
                                metric: s.metric.clone(),
                                ts,
                                sample_ts: fp.ts,
                                value: SampleValue::Float(fp.val),
                            });
                        }
                    } else if !hp.hist.is_stale() {
                        self.total_queryable += 1;
                        self.samples_read += 1;
                        let mut hist = hp.hist.clone();
                        if self.stats_hint_mode
                            && hp.reset_from_prior
                            && hist.counter_reset_hint == CounterResetHint::Unknown
                        {
                            hist.counter_reset_hint = CounterResetHint::CounterReset;
                        }
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: hp.ts,
                            value: SampleValue::Histogram(Box::new(hist)),
                        });
                    }
                }
                (Some(fp), None) => {
                    if !is_stale_nan(fp.val) {
                        self.total_queryable += 1;
                        self.samples_read += 1;
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: fp.ts,
                            value: SampleValue::Float(fp.val),
                        });
                    }
                }
                (None, Some(hp)) => {
                    if !hp.hist.is_stale() {
                        self.total_queryable += 1;
                        self.samples_read += 1;
                        let mut hist = hp.hist.clone();
                        if self.stats_hint_mode
                            && hp.reset_from_prior
                            && hist.counter_reset_hint == CounterResetHint::Unknown
                        {
                            hist.counter_reset_hint = CounterResetHint::CounterReset;
                        }
                        out.push(Sample {
                            metric: s.metric.clone(),
                            ts,
                            sample_ts: hp.ts,
                            value: SampleValue::Histogram(Box::new(hist)),
                        });
                    }
                }
                (None, None) => {}
            }
        }
        self.peak_samples = self.peak_samples.max(out.len());
        Ok(EvalValue::Vector(out))
    }

    /// Direct `timestamp(vs)` evaluation matching Prometheus `rangeEvalTimestampFunctionOverVectorSelector`:
    /// always looks up the stored sample timestamp in `(eval_ts - lookback, eval_ts]` (even if `vs.smoothed`).
    pub(super) fn eval_timestamp_vector_selector(
        &mut self,
        vs: &VectorSelector,
        ts: i64,
    ) -> Result<Vec<Sample>, EvalError> {
        let eval_ts = self
            .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
            .saturating_sub(vs.offset_ms);
        let lo = eval_ts.saturating_sub(self.lookback_ms);
        let key = vs as *const VectorSelector as usize;
        let series = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
        let mut out = Vec::new();
        for s in series {
            let f_idx = s.floats.partition_point(|p| p.ts <= eval_ts);
            let f_cand = (f_idx > 0)
                .then(|| s.floats[f_idx - 1])
                .filter(|p| p.ts > lo);
            let h_idx = s.histograms.partition_point(|p| p.ts <= eval_ts);
            let h_cand = (h_idx > 0)
                .then(|| &s.histograms[h_idx - 1])
                .filter(|p| p.ts > lo);
            let stored_ts = match (f_cand, h_cand) {
                (Some(fp), Some(hp)) => {
                    if fp.ts >= hp.ts {
                        (!is_stale_nan(fp.val)).then_some(fp.ts)
                    } else {
                        (!hp.hist.is_stale()).then_some(hp.ts)
                    }
                }
                (Some(fp), None) => (!is_stale_nan(fp.val)).then_some(fp.ts),
                (None, Some(hp)) => (!hp.hist.is_stale()).then_some(hp.ts),
                (None, None) => None,
            };
            if let Some(sample_ts) = stored_ts {
                self.total_queryable += 1;
                self.samples_read += 1;
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float((sample_ts as f64) / 1000.0),
                });
            }
        }
        self.peak_samples = self.peak_samples.max(out.len());
        Ok(out)
    }

    pub(super) fn eval_matrix_selector(
        &mut self,
        ms: &MatrixSelector,
        ts: i64,
    ) -> Result<EvalValue, EvalError> {
        let vs = &ms.vector;
        let eval_ts = self
            .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
            .saturating_sub(vs.offset_ms);
        let range_start = eval_ts.saturating_sub(ms.range_ms);
        let key = vs as *const VectorSelector as usize;
        let series = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
        let mut out = Vec::new();
        for s in series {
            let (f_lo, f_hi) = matrix_window_bounds(
                &s.floats,
                |p| p.ts,
                range_start,
                eval_ts,
                self.lookback_ms,
                vs.anchored,
                vs.smoothed,
            );
            let floats: Vec<FPoint> = s.floats[f_lo..f_hi]
                .iter()
                .copied()
                .filter(|p| !is_stale_nan(p.val))
                .collect();
            let (h_lo, h_hi) = matrix_window_bounds(
                &s.histograms,
                |p| p.ts,
                range_start,
                eval_ts,
                self.lookback_ms,
                vs.anchored,
                vs.smoothed,
            );
            let histograms: Vec<HPoint> = s.histograms[h_lo..h_hi]
                .iter()
                .filter(|p| !p.hist.is_stale())
                .map(|p| {
                    let mut hp = p.clone();
                    if self.stats_hint_mode
                        && hp.reset_from_prior
                        && hp.hist.counter_reset_hint == CounterResetHint::Unknown
                    {
                        hp.hist.counter_reset_hint = CounterResetHint::CounterReset;
                    }
                    hp
                })
                .collect();
            if !floats.is_empty() || !histograms.is_empty() {
                let win_samples = floats.len()
                    + histograms
                        .iter()
                        .map(|h| h.hist.sample_size())
                        .sum::<usize>();
                self.total_queryable += win_samples;
                if self.step_ms == 0 || self.range_step_idx == 0 {
                    self.samples_read += win_samples;
                } else if vs.timestamp_ms.is_none() && vs.start_or_end.is_none() {
                    self.samples_read += count_samples_after(
                        &floats,
                        &histograms,
                        eval_ts.saturating_sub(self.step_ms),
                    );
                }
                out.push(Series {
                    metric: s.metric.clone(),
                    floats,
                    histograms,
                });
            }
        }
        Ok(EvalValue::Matrix(out))
    }
}

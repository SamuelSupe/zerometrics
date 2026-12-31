//! `*_over_time`, `deriv`, `predict_linear`, and zero-copy borrowed pure-float range kernels.
use super::rate::{
    extended_float_rate, is_st_reset, maybe_warn_not_counter, pick_first_float_index,
    standard_float_rate,
};
use crate::{
    aggregators::{calc_quantile, kahan_add},
    ast::Expr,
    value::{
        Annotations, FPoint, Labels, Sample, SampleValue, Series, format_go_g, go_quote_bytes,
    },
};
use hashbrown::HashMap;

/// Reusable per-series scratch buffers for zero-allocation borrowed range evaluation.
#[derive(Default)]
pub(crate) struct BorrowedRangeScratch {
    vals: Vec<f64>,
}

pub(crate) fn can_eval_range_float_borrowed(func: &str) -> bool {
    matches!(
        func,
        "deriv"
            | "predict_linear"
            | "stddev_over_time"
            | "stdvar_over_time"
            | "sum_over_time"
            | "avg_over_time"
            | "min_over_time"
            | "max_over_time"
            | "count_over_time"
            | "present_over_time"
            | "last_over_time"
            | "first_over_time"
            | "quantile_over_time"
            | "rate"
            | "increase"
            | "delta"
            | "irate"
            | "idelta"
            | "resets"
            | "changes"
    )
}

pub(crate) fn range_func_keeps_name(func: &str) -> bool {
    matches!(func, "last_over_time" | "first_over_time")
}

/// Shared linear regression kernel matching Prometheus `linearRegression` (`promql/functions.go:2275`).
pub(crate) fn linear_regression_floats(floats: &[FPoint], intercept_time: i64) -> (f64, f64) {
    let n = floats.len() as f64;
    let init_y = floats[0].val;
    let const_val = floats[1..].iter().all(|p| p.val == init_y);
    if const_val {
        if init_y.is_infinite() {
            return (f64::NAN, f64::NAN);
        }
        return (0.0, init_y);
    }
    let (sum_x, sum_y, sum_xy, sum_x2) = zm_core::kernel::promql::linear_regression(
        FPoint::as_point24_slice(floats),
        intercept_time,
    );
    let cov_xy = sum_xy - sum_x * sum_y / n;
    let var_x = sum_x2 - sum_x * sum_x / n;
    let slope = cov_xy / var_x;
    let intercept = sum_y / n - slope * sum_x / n;
    (slope, intercept)
}

pub(crate) fn sum_over_time_floats(floats: &[FPoint]) -> f64 {
    let mut sum = floats[0].val;
    let mut c = 0.0;
    for p in &floats[1..] {
        kahan_add(&mut sum, &mut c, p.val);
    }
    sum + c
}

pub(crate) fn avg_over_time_floats(floats: &[FPoint]) -> f64 {
    let mut sum = floats[0].val;
    let mut c = 0.0;
    let mut incremental = false;
    let mut mean = sum;
    for (idx, p) in floats.iter().enumerate().skip(1) {
        let n = (idx + 1) as f64;
        if !incremental {
            let mut nv = sum;
            let mut nc = c;
            kahan_add(&mut nv, &mut nc, p.val);
            if !nv.is_infinite() || p.val.is_infinite() {
                sum = nv;
                c = nc;
            } else {
                incremental = true;
                let prev_n = idx as f64;
                mean = sum / prev_n;
                c /= prev_n;
                let q = prev_n / n;
                mean *= q;
                c *= q;
                kahan_add(&mut mean, &mut c, p.val / n);
            }
        } else if p.val.is_infinite() {
            mean += p.val;
            c = 0.0;
        } else {
            let q = (idx as f64) / n;
            mean *= q;
            c *= q;
            kahan_add(&mut mean, &mut c, p.val / n);
        }
    }
    if incremental {
        mean + c
    } else {
        let n = floats.len() as f64;
        sum / n + c / n
    }
}

fn min_max_over_time_floats(floats: &[FPoint], is_max: bool) -> f64 {
    zm_core::kernel::promql::point24_extrema(FPoint::as_point24_slice(floats), is_max)
}

pub(crate) fn stddev_var_over_time_floats(floats: &[FPoint], is_dev: bool) -> f64 {
    let mut mean = floats[0].val;
    let mut c_mean = 0.0;
    let mut aux = 0.0;
    let mut c_aux = 0.0;
    let mut invalid = mean.is_nan() || mean.is_infinite();
    for (i, p) in floats.iter().enumerate().skip(1) {
        if p.val.is_nan() || p.val.is_infinite() {
            invalid = true;
            break;
        }
        let n = (i + 1) as f64;
        let d1 = p.val - (mean + c_mean);
        kahan_add(&mut mean, &mut c_mean, d1 / n);
        let d2 = p.val - (mean + c_mean);
        kahan_add(&mut aux, &mut c_aux, d1 * d2);
    }
    if invalid {
        f64::NAN
    } else {
        let var = ((aux + c_aux) / (floats.len() as f64)).max(0.0);
        if is_dev { var.sqrt() } else { var }
    }
}

pub(crate) fn eval_linear_regression(
    matrix: Vec<Series>,
    ts: i64,
    predict_secs: Option<f64>,
    arg_pos: usize,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if !s.histograms.is_empty() && !s.floats.is_empty() {
            let mname = s.metric.get("__name__");
            annos.info_at(
                format!(
                    "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                    go_quote_bytes(mname.as_bytes())
                ),
                arg_pos,
            );
        }
        if s.floats.len() < 2 {
            continue;
        }
        let val = if let Some(t) = predict_secs {
            let (slope, intercept) = linear_regression_floats(&s.floats, ts);
            slope * t + intercept
        } else {
            linear_regression_floats(&s.floats, s.floats[0].ts).0
        };
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(val),
        });
    }
    out
}

pub(crate) fn eval_count_over_time(matrix: Vec<Series>, ts: i64) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        let n = s.floats.len() + s.histograms.len();
        if n > 0 {
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(n as f64),
            });
        }
    }
    out
}

pub(crate) fn eval_present_over_time(matrix: Vec<Series>, ts: i64) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if !s.is_empty() {
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(1.0),
            });
        }
    }
    out
}

pub(crate) fn eval_first_last_over_time(
    matrix: Vec<Series>,
    ts: i64,
    is_last: bool,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        let f = if is_last {
            s.floats.last()
        } else {
            s.floats.first()
        };
        let h = if is_last {
            s.histograms.last()
        } else {
            s.histograms.first()
        };
        let chosen = match (f, h) {
            (Some(fp), Some(hp)) => {
                if (is_last && fp.ts >= hp.ts) || (!is_last && fp.ts <= hp.ts) {
                    SampleValue::Float(fp.val)
                } else {
                    SampleValue::Histogram(Box::new(hp.hist.clone()))
                }
            }
            (Some(fp), None) => SampleValue::Float(fp.val),
            (None, Some(hp)) => SampleValue::Histogram(Box::new(hp.hist.clone())),
            (None, None) => continue,
        };
        out.push(Sample {
            metric: s.metric,
            ts,
            sample_ts: ts,
            value: chosen,
        });
    }
    out
}

pub(crate) fn eval_min_max_over_time(
    matrix: Vec<Series>,
    ts: i64,
    is_max: bool,
    arg_pos: usize,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if s.floats.is_empty() {
            continue;
        }
        if !s.histograms.is_empty() {
            let mname = s.metric.get("__name__");
            annos.info_at(
                format!(
                    "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                    go_quote_bytes(mname.as_bytes())
                ),
                arg_pos,
            );
        }
        let best = min_max_over_time_floats(&s.floats, is_max);
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(best),
        });
    }
    out
}

pub(crate) fn eval_sum_avg_over_time(
    matrix: Vec<Series>,
    ts: i64,
    is_avg: bool,
    arg_pos: usize,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    // 0-ULP bit-exact 4-series lockstep NEON Kahan summation for groups of 4 equal-length float series.
    let mut precomputed: Vec<Option<(f64, f64)>> = vec![None; matrix.len()];
    if matrix.len() >= 4 && zm_core::kernel::enabled() {
        let mut by_len: HashMap<usize, Vec<usize>> = HashMap::new();
        for (idx, s) in matrix.iter().enumerate() {
            if s.histograms.is_empty() && s.floats.len() >= 4 {
                by_len.entry(s.floats.len()).or_default().push(idx);
            }
        }
        for indices in by_len.values() {
            for chunk in indices.as_chunks::<4>().0 {
                let res = zm_core::kernel::promql::kahan_sum4(
                    FPoint::as_point24_slice(&matrix[chunk[0]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[1]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[2]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[3]].floats),
                );
                for (k, &si) in chunk.iter().enumerate() {
                    precomputed[si] = res[k];
                }
            }
        }
    }
    for (series_idx, s) in matrix.into_iter().enumerate() {
        if !s.floats.is_empty() && !s.histograms.is_empty() {
            let mname = s.metric.get("__name__");
            annos.warn_at(
                format!(
                    "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                    go_quote_bytes(mname.as_bytes())
                ),
                arg_pos,
            );
            continue;
        }
        if !s.floats.is_empty() {
            let v = if let Some((sum, c)) = precomputed[series_idx] {
                if is_avg {
                    let n = s.floats.len() as f64;
                    sum / n + c / n
                } else {
                    sum + c
                }
            } else if is_avg {
                avg_over_time_floats(&s.floats)
            } else {
                sum_over_time_floats(&s.floats)
            };
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(v),
            });
        } else if !s.histograms.is_empty() {
            let mname = s.metric.get("__name__").to_owned();
            let mut acc =
                crate::histogram::HistAccumulator::new(s.histograms[0].hist.clone(), is_avg);
            let mut ok = true;
            for hp in &s.histograms[1..] {
                if acc.add(&hp.hist).is_err() {
                    annos.warn_at(
                        format!(
                            "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                            go_quote_bytes(mname.as_bytes())
                        ),
                        arg_pos,
                    );
                    ok = false;
                    break;
                }
            }
            if ok {
                if acc.counter_reset_collision() {
                    annos.warn_at(
                        "PromQL warning: conflicting counter resets during histogram aggregation",
                        arg_pos,
                    );
                }
                if acc.reconciled() {
                    annos.info_at(
                        "PromQL info: mismatched custom buckets were reconciled during aggregation",
                        arg_pos,
                    );
                }
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Histogram(Box::new(acc.finish())),
                });
            }
        }
    }
    out
}

pub(crate) fn eval_stddev_var_over_time(
    matrix: Vec<Series>,
    ts: i64,
    is_dev: bool,
    arg_pos: usize,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    // 0-ULP bit-exact 4-series lockstep Welford+Kahan variance for groups of 4 equal-length series.
    let mut precomputed: Vec<Option<f64>> = vec![None; matrix.len()];
    if matrix.len() >= 4 && zm_core::kernel::enabled() {
        let mut by_len: HashMap<usize, Vec<usize>> = HashMap::new();
        for (idx, s) in matrix.iter().enumerate() {
            if s.floats.len() >= 4 {
                by_len.entry(s.floats.len()).or_default().push(idx);
            }
        }
        for indices in by_len.values() {
            for chunk in indices.as_chunks::<4>().0 {
                let res = zm_core::kernel::promql::welford_var4(
                    FPoint::as_point24_slice(&matrix[chunk[0]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[1]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[2]].floats),
                    FPoint::as_point24_slice(&matrix[chunk[3]].floats),
                );
                for (k, &si) in chunk.iter().enumerate() {
                    precomputed[si] = res[k];
                }
            }
        }
    }
    for (series_idx, s) in matrix.into_iter().enumerate() {
        if s.floats.is_empty() {
            continue;
        }
        if !s.histograms.is_empty() {
            let mname = s.metric.get("__name__");
            annos.info_at(
                format!(
                    "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                    go_quote_bytes(mname.as_bytes())
                ),
                arg_pos,
            );
        }
        let v = if let Some(aux_total) = precomputed[series_idx] {
            let var = (aux_total / (s.floats.len() as f64)).max(0.0);
            if is_dev { var.sqrt() } else { var }
        } else {
            stddev_var_over_time_floats(&s.floats, is_dev)
        };
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(v),
        });
    }
    out
}

pub(crate) fn eval_quantile_over_time(
    q: f64,
    matrix: Vec<Series>,
    ts: i64,
    q_pos: usize,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if q.is_nan() || !(0.0..=1.0).contains(&q) {
            annos.warn_at(
                format!(
                    "PromQL warning: quantile value should be between 0 and 1, got {}",
                    format_go_g(q)
                ),
                q_pos,
            );
        }
        if !s.histograms.is_empty() && !s.floats.is_empty() {
            let mname = s.metric.get("__name__");
            annos.info_at(
                format!(
                    "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                    go_quote_bytes(mname.as_bytes())
                ),
                q_pos,
            );
        }
        if s.floats.is_empty() {
            continue;
        }
        let mut vals: Vec<f64> = s.floats.iter().map(|p| p.val).collect();
        let v = calc_quantile(q, &mut vals);
        out.push(Sample {
            metric: s.metric.drop_name(),
            ts,
            sample_ts: ts,
            value: SampleValue::Float(v),
        });
    }
    out
}

/// Zero-copy, zero-label-clone range function evaluation over a borrowed pure-float window `&[FPoint]`.
/// Shares the exact same numerical kernels and annotation logic as the general matrix path.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_range_float_borrowed(
    func: &str,
    floats: &[FPoint],
    metric: &Labels,
    raw_matrix_arg: &Expr,
    scalar_arg: Option<(f64, usize)>,
    ts: i64,
    range_start: i64,
    range_end: i64,
    lookback_ms: i64,
    anchored: bool,
    smoothed: bool,
    use_st: bool,
    warned_counter: &mut bool,
    scratch: &mut BorrowedRangeScratch,
    annos: &mut Annotations,
) -> Option<f64> {
    if floats.is_empty() {
        return None;
    }
    match func {
        "count_over_time" => Some(floats.len() as f64),
        "present_over_time" => Some(1.0),
        "last_over_time" => Some(floats.last().unwrap().val),
        "first_over_time" => Some(floats[0].val),
        "deriv" => {
            if floats.len() < 2 {
                return None;
            }
            Some(linear_regression_floats(floats, floats[0].ts).0)
        }
        "predict_linear" => {
            if floats.len() < 2 {
                return None;
            }
            let t = scalar_arg.map_or(f64::NAN, |(v, _)| v);
            let (slope, intercept) = linear_regression_floats(floats, ts);
            Some(slope * t + intercept)
        }
        "stddev_over_time" | "stdvar_over_time" => Some(stddev_var_over_time_floats(
            floats,
            func == "stddev_over_time",
        )),
        "min_over_time" | "max_over_time" => {
            Some(min_max_over_time_floats(floats, func == "max_over_time"))
        }
        "sum_over_time" => Some(sum_over_time_floats(floats)),
        "avg_over_time" => Some(avg_over_time_floats(floats)),
        "quantile_over_time" => {
            let (q, q_pos) = scalar_arg.unwrap_or((f64::NAN, 0));
            if q.is_nan() || !(0.0..=1.0).contains(&q) {
                annos.warn_at(
                    format!(
                        "PromQL warning: quantile value should be between 0 and 1, got {}",
                        format_go_g(q)
                    ),
                    q_pos,
                );
            }
            scratch.vals.clear();
            scratch.vals.extend(floats.iter().map(|p| p.val));
            Some(calc_quantile(q, &mut scratch.vals))
        }
        "rate" | "increase" | "delta" => {
            let is_counter = func != "delta";
            let is_rate = func == "rate";
            let val = if anchored || smoothed {
                extended_float_rate(
                    floats,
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
                    floats,
                    metric.get("__name__"),
                    raw_matrix_arg.pos(),
                    range_start,
                    range_end,
                    is_counter,
                    is_rate,
                    use_st,
                    annos,
                )
            };
            if val.is_some() && is_counter && !*warned_counter {
                *warned_counter = true;
                maybe_warn_not_counter(raw_matrix_arg, metric, annos);
            }
            val
        }
        "irate" | "idelta" => {
            if floats.len() < 2 {
                return None;
            }
            let last = floats[floats.len() - 1];
            let prev = floats[floats.len() - 2];
            let sampled_interval = last.ts - prev.ts;
            if sampled_interval == 0 {
                return None;
            }
            let is_rate = func == "irate";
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
            Some(v)
        }
        "resets" => {
            let start_i = pick_first_float_index(floats, range_start, lookback_ms, anchored)?;
            let slice = &floats[start_i..];
            let mut resets = 0u64;
            for i in 1..slice.len() {
                if slice[i].val < slice[i - 1].val
                    || (use_st
                        && is_st_reset(slice[i - 1].st, slice[i - 1].ts, slice[i].st, slice[i].ts))
                {
                    resets += 1;
                }
            }
            Some(resets as f64)
        }
        "changes" => {
            let start_i = pick_first_float_index(floats, range_start, lookback_ms, anchored)?;
            let slice = &floats[start_i..];
            let mut changes = 0u64;
            let mut prev = slice[0].val;
            for p in &slice[1..] {
                let curr = p.val;
                if curr != prev && !(curr.is_nan() && prev.is_nan()) {
                    changes += 1;
                }
                prev = curr;
            }
            Some(changes as f64)
        }
        _ => None,
    }
}

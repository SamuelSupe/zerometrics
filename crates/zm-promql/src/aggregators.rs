//! All 12 Prometheus 3.17.0 PromQL aggregation operators with exact NaN, Kahan/Neumaier,
//! and native histogram semantics.
use crate::{
    ast::AggOp,
    histogram::HistAccumulator,
    value::{Annotations, Labels, Sample, SampleValue, format_go_g, go_quote_bytes},
};
use anyhow::{Result, bail};
use hashbrown::HashMap;

/// Exact float64 boundary for Go `math.MaxInt64` (`2^63`, not representable as `i64`).
pub(crate) const MAX_INT64_F64: f64 = 9_223_372_036_854_775_808.0;

/// Kahan/Neumaier compensated addition matching Prometheus `kahanSumInc`.
#[inline]
pub fn kahan_add(sum: &mut f64, c: &mut f64, inc: f64) {
    let t = *sum + inc;
    if t.is_infinite() || sum.is_infinite() || inc.is_infinite() {
        *sum = t;
        *c = 0.0;
        return;
    }
    if sum.abs() >= inc.abs() {
        *c += (*sum - t) + inc;
    } else {
        *c += (inc - t) + *sum;
    }
    *sum = t;
}

/// Prometheus `quantile` over float slice (linear interpolation matching `quantile()` in Go).
/// Uses O(n) quickselect (`select_nth_unstable_by`) for bit-exact results without a full sort.
pub fn calc_quantile(q: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    let cmp = |a: &f64, b: &f64| match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => a.total_cmp(b),
    };
    let n = values.len() as f64;
    let rank = q * (n - 1.0);
    let lower_idx = (rank.floor() as usize).min(values.len() - 1);
    let upper_idx = (rank.ceil() as usize).min(values.len() - 1);
    let (_, lower_val, right) = values.select_nth_unstable_by(lower_idx, cmp);
    let lo = *lower_val;
    if lower_idx == upper_idx {
        return lo;
    }
    let hi = *right.iter().min_by(|a, b| cmp(a, b)).unwrap_or(&lo);
    let weight = rank - (lower_idx as f64);
    if weight == 0.0 {
        return lo;
    }
    // Match Prometheus `quantile.go:693`: identical samples avoid rounding error & underflow.
    if lo == hi && lo.to_bits() == hi.to_bits() {
        return lo;
    }
    lo * (1.0 - weight) + hi * weight
}

/// Validate `topk`/`bottomk` parameter `k` matching Prometheus 3.17.0 `rangeEvalAgg`.
/// Returns `Ok(None)` when `k < 1` (empty output), `Ok(Some(k))` when valid, or an execution error.
pub(crate) fn validate_k_param(p: f64) -> Result<Option<usize>> {
    if p < 1.0 {
        return Ok(None);
    }
    if p.is_nan() {
        bail!("Parameter value is NaN");
    }
    if p >= MAX_INT64_F64 {
        bail!("Scalar value {} overflows int64", format_go_g(p));
    }
    Ok(Some(p as usize))
}

#[derive(Default)]
struct GroupState {
    labels: Labels,
    count: usize,
    mean: f64,
    c_mean: f64,
    incremental_mean: bool,
    value: f64,
    c_val: f64,
    aux: f64, // for Welford variance
    c_aux: f64,
    floats: Vec<f64>,
    hist: Option<HistAccumulator>,
    has_float: bool,
    has_hist: bool,
    invalid_hist: bool,
    samples: Vec<Sample>,
}

#[derive(Clone, Copy)]
pub struct AggPositions {
    pub agg_pos: usize,
    pub expr_pos: usize,
    pub param_pos: usize,
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_aggregation(
    op: AggOp,
    input: Vec<Sample>,
    param_scalar: Option<f64>,
    param_string: Option<(&str, &[u8])>,
    grouping: &[String],
    without: bool,
    ts: i64,
    positions: AggPositions,
    annos: &mut Annotations,
) -> Result<Vec<Sample>> {
    if op == AggOp::Quantile {
        let q = param_scalar.unwrap_or(f64::NAN);
        if q.is_nan() || !(0.0..=1.0).contains(&q) {
            annos.warn_at(
                format!(
                    "PromQL warning: quantile value should be between 0 and 1, got {}",
                    format_go_g(q)
                ),
                positions.param_pos,
            );
        }
    }

    // Validate topk/bottomk parameter BEFORE empty-input early exit (matches Prometheus 3.17.0).
    let k = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
        let p = param_scalar.unwrap_or(0.0);
        match validate_k_param(p)? {
            Some(k) => k,
            None => return Ok(Vec::new()),
        }
    } else {
        0
    };

    if op == AggOp::CountValues {
        return eval_count_values(input, param_string, grouping, without, ts);
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }

    let mut groups: HashMap<Labels, usize> = HashMap::new();
    let mut states: Vec<GroupState> = Vec::new();
    for sample in input {
        let group_key = if without {
            sample.metric.drop_labels(grouping, true)
        } else {
            sample.metric.keep_labels(grouping)
        };
        let idx = if let Some(&i) = groups.get(&group_key) {
            i
        } else {
            let i = states.len();
            groups.insert(group_key.clone(), i);
            states.push(GroupState {
                labels: group_key,
                ..Default::default()
            });
            i
        };
        accumulate_sample(op, &mut states[idx], sample, positions, annos);
    }

    let mut out = Vec::with_capacity(states.len());
    for g in states {
        finalize_group(op, g, k, param_scalar, ts, positions, annos, &mut out);
    }
    Ok(out)
}

/// Prometheus `aggregationCountValues`: sets `valueLabel` on each sample FIRST,
/// then applies `without(...)` or `by(..., valueLabel)` grouping.
fn eval_count_values(
    input: Vec<Sample>,
    param_string: Option<(&str, &[u8])>,
    grouping: &[String],
    without: bool,
    ts: i64,
) -> Result<Vec<Sample>> {
    let (lbl_name, lbl_raw) = param_string.unwrap_or(("", b""));
    if lbl_name.is_empty() || std::str::from_utf8(lbl_raw).is_err() {
        bail!("invalid label name {}", go_quote_bytes(lbl_raw));
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let mut keep_by: Vec<String> = Vec::new();
    if !without {
        keep_by.reserve(grouping.len() + 1);
        keep_by.extend_from_slice(grouping);
        if !keep_by.iter().any(|g| g == lbl_name) {
            keep_by.push(lbl_name.to_owned());
        }
    }
    let mut merged: HashMap<Labels, usize> = HashMap::new();
    for mut s in input {
        let formatted = match s.value {
            SampleValue::Float(v) => crate::format::format_float_fixed_go(v),
            SampleValue::Histogram(h) => h.prometheus_string(),
        };
        s.metric.set(lbl_name, formatted);
        let group_metric = if without {
            s.metric.drop_labels(grouping, true)
        } else {
            s.metric.keep_labels(&keep_by)
        };
        *merged.entry(group_metric).or_insert(0) += 1;
    }
    let out = merged
        .into_iter()
        .map(|(metric, cnt)| Sample {
            metric,
            ts,
            sample_ts: ts,
            value: SampleValue::Float(cnt as f64),
        })
        .collect();
    Ok(out)
}

fn accumulate_sample(
    op: AggOp,
    g: &mut GroupState,
    sample: Sample,
    positions: AggPositions,
    annos: &mut Annotations,
) {
    g.count += 1;
    match op {
        AggOp::Topk | AggOp::Bottomk => {
            if sample.value.is_histogram() {
                annos.info_at(
                    format!(
                        "PromQL info: ignored histogram in {} aggregation",
                        op.as_str()
                    ),
                    positions.agg_pos,
                );
                return;
            }
            g.samples.push(sample);
        }
        AggOp::Sum => accumulate_sum_or_avg(g, sample, false, positions, annos),
        AggOp::Avg => accumulate_sum_or_avg(g, sample, true, positions, annos),
        AggOp::Min => match sample.value {
            SampleValue::Float(v) => {
                g.has_float = true;
                if g.floats.is_empty() {
                    g.value = v;
                    g.floats.push(v);
                } else if g.value.is_nan() || v < g.value {
                    g.value = v;
                }
            }
            SampleValue::Histogram(_) => {
                annos.info_at(
                    "PromQL info: ignored histogram in min aggregation",
                    positions.expr_pos,
                );
            }
        },
        AggOp::Max => match sample.value {
            SampleValue::Float(v) => {
                g.has_float = true;
                if g.floats.is_empty() {
                    g.value = v;
                    g.floats.push(v);
                } else if g.value.is_nan() || v > g.value {
                    g.value = v;
                }
            }
            SampleValue::Histogram(_) => {
                annos.info_at(
                    "PromQL info: ignored histogram in max aggregation",
                    positions.expr_pos,
                );
            }
        },
        AggOp::Count | AggOp::Group => {}
        AggOp::Stddev | AggOp::Stdvar => match sample.value {
            SampleValue::Float(v) => {
                g.has_float = true;
                let n = (g.floats.len() + 1) as f64;
                g.floats.push(v);
                if g.floats.len() == 1 {
                    g.mean = v;
                    g.aux = 0.0;
                } else {
                    let delta1 = v - (g.mean + g.c_mean);
                    kahan_add(&mut g.mean, &mut g.c_mean, delta1 / n);
                    let delta2 = v - (g.mean + g.c_mean);
                    kahan_add(&mut g.aux, &mut g.c_aux, delta1 * delta2);
                }
            }
            SampleValue::Histogram(_) => {
                annos.info_at(
                    format!(
                        "PromQL info: ignored histogram in {} aggregation",
                        op.as_str()
                    ),
                    positions.expr_pos,
                );
            }
        },
        AggOp::Quantile => match sample.value {
            SampleValue::Float(v) => {
                g.has_float = true;
                g.floats.push(v);
            }
            SampleValue::Histogram(_) => {
                annos.info_at(
                    "PromQL info: ignored histogram in quantile aggregation",
                    positions.expr_pos,
                );
            }
        },
        AggOp::CountValues => unreachable!(),
    }
}

fn accumulate_sum_or_avg(
    g: &mut GroupState,
    sample: Sample,
    is_avg: bool,
    positions: AggPositions,
    annos: &mut Annotations,
) {
    match sample.value {
        SampleValue::Float(v) => {
            g.has_float = true;
            if g.has_hist {
                return;
            }
            if !is_avg {
                if g.count == 1 {
                    g.value = v;
                } else {
                    kahan_add(&mut g.value, &mut g.c_val, v);
                }
                return;
            }
            if g.count == 1 {
                g.value = v;
                g.c_val = 0.0;
                g.mean = v;
                g.c_mean = 0.0;
            } else if !g.incremental_mean {
                let mut new_v = g.value;
                let mut new_c = g.c_val;
                kahan_add(&mut new_v, &mut new_c, v);
                if !new_v.is_infinite() || v.is_infinite() {
                    g.value = new_v;
                    g.c_val = new_c;
                } else {
                    g.incremental_mean = true;
                    let prev_n = (g.count - 1) as f64;
                    g.mean = g.value / prev_n;
                    g.c_mean = g.c_val / prev_n;
                    let n = g.count as f64;
                    let q = prev_n / n;
                    g.mean *= q;
                    g.c_mean *= q;
                    kahan_add(&mut g.mean, &mut g.c_mean, v / n);
                }
            } else if v.is_infinite() {
                g.mean += v;
                g.c_mean = 0.0;
            } else {
                let n = g.count as f64;
                let q = ((g.count - 1) as f64) / n;
                g.mean *= q;
                g.c_mean *= q;
                kahan_add(&mut g.mean, &mut g.c_mean, v / n);
            }
        }
        SampleValue::Histogram(h) => {
            let metric_name = sample.metric.get("__name__").to_owned();
            g.has_hist = true;
            if g.has_float || g.invalid_hist {
                return;
            }
            if let Some(acc) = &mut g.hist {
                if acc.add(&h).is_err() {
                    annos.warn_at(
                        format!(
                            "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                            go_quote_bytes(metric_name.as_bytes())
                        ),
                        positions.expr_pos,
                    );
                    g.hist = None;
                    g.invalid_hist = true;
                }
            } else {
                g.hist = Some(HistAccumulator::new(*h, is_avg));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finalize_group(
    op: AggOp,
    mut g: GroupState,
    k: usize,
    param_scalar: Option<f64>,
    ts: i64,
    positions: AggPositions,
    annos: &mut Annotations,
    out: &mut Vec<Sample>,
) {
    match op {
        AggOp::Topk | AggOp::Bottomk => {
            let descending = op == AggOp::Topk;
            let cmp = |a: &Sample, b: &Sample| {
                let va = a.value.as_float().unwrap_or(f64::NAN);
                let vb = b.value.as_float().unwrap_or(f64::NAN);
                match (va.is_nan(), vb.is_nan()) {
                    (true, true) => a.metric.cmp(&b.metric),
                    (true, false) => std::cmp::Ordering::Greater,
                    (false, true) => std::cmp::Ordering::Less,
                    (false, false) => {
                        let ord = if descending {
                            vb.total_cmp(&va)
                        } else {
                            va.total_cmp(&vb)
                        };
                        ord.then_with(|| a.metric.cmp(&b.metric))
                    }
                }
            };
            // Streaming O(N log K) selection via bounded heap / partial select instead of full O(N log N) sort.
            let take = k.min(g.samples.len());
            if take > 0 && take < g.samples.len() {
                g.samples.select_nth_unstable_by(take - 1, cmp);
                g.samples.truncate(take);
            }
            g.samples.sort_by(cmp);
            for mut s in g.samples {
                s.ts = ts;
                out.push(s);
            }
        }
        AggOp::Sum | AggOp::Avg => {
            let is_avg = op == AggOp::Avg;
            if g.has_float && g.has_hist {
                annos.warn_at(
                    "PromQL warning: encountered a mix of histograms and floats for aggregation",
                    positions.expr_pos,
                );
                return;
            }
            if g.invalid_hist {
                return;
            }
            if g.has_hist {
                if let Some(acc) = g.hist {
                    if acc.counter_reset_collision() {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram aggregation",
                            positions.expr_pos,
                        );
                    }
                    if acc.reconciled() {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during aggregation",
                            positions.expr_pos,
                        );
                    }
                    out.push(Sample {
                        metric: g.labels,
                        ts,
                        sample_ts: ts,
                        value: SampleValue::Histogram(Box::new(acc.finish())),
                    });
                }
            } else if g.has_float {
                let res = if !is_avg {
                    g.value + g.c_val
                } else if g.incremental_mean {
                    g.mean + g.c_mean
                } else {
                    let n = g.count as f64;
                    g.value / n + g.c_val / n
                };
                out.push(Sample {
                    metric: g.labels,
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(res),
                });
            }
        }
        AggOp::Min | AggOp::Max => {
            if g.has_float {
                out.push(Sample {
                    metric: g.labels,
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(g.value),
                });
            }
        }
        AggOp::Count => {
            out.push(Sample {
                metric: g.labels,
                ts,
                sample_ts: ts,
                value: SampleValue::Float(g.count as f64),
            });
        }
        AggOp::Group => {
            out.push(Sample {
                metric: g.labels,
                ts,
                sample_ts: ts,
                value: SampleValue::Float(1.0),
            });
        }
        AggOp::Stdvar | AggOp::Stddev => {
            if g.has_float {
                let n = g.floats.len() as f64;
                let res = if g.floats.iter().any(|v| v.is_nan() || v.is_infinite()) {
                    f64::NAN
                } else {
                    let var = ((g.aux + g.c_aux) / n).max(0.0);
                    if op == AggOp::Stddev { var.sqrt() } else { var }
                };
                out.push(Sample {
                    metric: g.labels,
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(res),
                });
            }
        }
        AggOp::Quantile => {
            if g.has_float {
                let q = param_scalar.unwrap_or(f64::NAN);
                let v = calc_quantile(q, &mut g.floats);
                out.push(Sample {
                    metric: g.labels,
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(v),
                });
            }
        }
        AggOp::CountValues => unreachable!(),
    }
}

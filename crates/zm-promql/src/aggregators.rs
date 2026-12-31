//! All 12 Prometheus 3.17.0 PromQL aggregation operators with exact NaN, Kahan/Neumaier,
//! and native histogram semantics.
use crate::{
    ast::AggOp,
    histogram::HistAccumulator,
    value::{Annotations, Labels, Sample, SampleValue, format_go_g, go_quote_bytes},
};
use anyhow::{Result, bail};
use hashbrown::HashMap;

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

/// Prometheus `quantile` over float slice (linear interpolation matching `vectorElem` in Go).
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
    lo * (1.0 - weight) + hi * weight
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
    // Emit invalid quantile warning (matching Prometheus engine.go:2314-2320) even if input is empty?
    // Check: in Prometheus, invalid quantile warning is emitted when param is outside [0, 1] or NaN.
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
    // Validate topk/bottomk parameter BEFORE empty-input early exit (matches Prometheus 3.17.0!)
    let k: usize = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
        let p = param_scalar.unwrap_or(0.0);
        if p.is_nan() {
            bail!("Parameter value is NaN");
        }
        if p <= 0.0 {
            return Ok(Vec::new());
        }
        if p >= usize::MAX as f64 {
            usize::MAX
        } else {
            p as usize
        }
    } else {
        0
    };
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
        let g = &mut states[idx];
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
                    continue;
                }
                g.samples.push(sample);
            }
            AggOp::CountValues => {
                g.samples.push(sample);
            }
            AggOp::Sum => match sample.value {
                SampleValue::Float(v) => {
                    g.has_float = true;
                    if g.has_hist {
                        continue;
                    }
                    if g.count == 1 {
                        g.value = v;
                    } else {
                        kahan_add(&mut g.value, &mut g.c_val, v);
                    }
                }
                SampleValue::Histogram(h) => {
                    let metric_name = sample.metric.get("__name__").to_owned();
                    g.has_hist = true;
                    if g.has_float || g.invalid_hist {
                        continue;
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
                        g.hist = Some(HistAccumulator::new(*h, false));
                    }
                }
            },
            AggOp::Avg => match sample.value {
                SampleValue::Float(v) => {
                    g.has_float = true;
                    if g.has_hist {
                        continue;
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
                        if !new_v.is_infinite() {
                            g.value = new_v;
                            g.c_val = new_c;
                        } else {
                            // Overflow: switch to exact Prometheus incremental mean!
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
                        continue;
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
                        g.hist = Some(HistAccumulator::new(*h, true));
                    }
                }
            },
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
            AggOp::Count | AggOp::Group => {
                // Counts both float and histogram samples!
            }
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
        }
    }

    let mut out = Vec::with_capacity(states.len());
    if op == AggOp::CountValues {
        let (lbl_name, lbl_raw) = param_string.unwrap_or(("", b""));
        if lbl_name.is_empty() || std::str::from_utf8(lbl_raw).is_err() {
            bail!("invalid label name {}", go_quote_bytes(lbl_raw));
        }
        let mut merged: HashMap<Labels, usize> = HashMap::new();
        for g in states {
            for s in g.samples {
                let formatted = match s.value {
                    SampleValue::Float(v) => {
                        let v = if v == 0.0 { 0.0 } else { v };
                        crate::format::format_float_go(v)
                    }
                    SampleValue::Histogram(h) => h.prometheus_string(),
                };
                let mut metric = g.labels.clone();
                metric.set(lbl_name, formatted);
                *merged.entry(metric).or_insert(0) += 1;
            }
        }
        for (metric, cnt) in merged {
            out.push(Sample {
                metric,
                ts,
                sample_ts: ts,
                value: SampleValue::Float(cnt as f64),
            });
        }
        return Ok(out);
    }
    for mut g in states {
        match op {
            AggOp::Topk | AggOp::Bottomk => {
                let descending = op == AggOp::Topk;
                g.samples.sort_by(|a, b| {
                    let va = a.value.as_float().unwrap_or(f64::NAN);
                    let vb = b.value.as_float().unwrap_or(f64::NAN);
                    // Prometheus topk/bottomk puts NaN at the END regardless of direction!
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
                });
                for mut s in g.samples.into_iter().take(k) {
                    s.ts = ts;
                    out.push(s);
                }
            }
            AggOp::CountValues => unreachable!(),
            AggOp::Sum => {
                if g.has_float && g.has_hist {
                    annos.warn_at(
                        "PromQL warning: encountered a mix of histograms and floats for aggregation",
                        positions.expr_pos,
                    );
                    continue;
                }
                if g.invalid_hist {
                    continue;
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
                    out.push(Sample {
                        metric: g.labels,
                        ts,
                        sample_ts: ts,
                        value: SampleValue::Float(g.value + g.c_val),
                    });
                }
            }
            AggOp::Avg => {
                if g.has_float && g.has_hist {
                    annos.warn_at(
                        "PromQL warning: encountered a mix of histograms and floats for aggregation",
                        positions.expr_pos,
                    );
                    continue;
                }
                if g.invalid_hist {
                    continue;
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
                    let n = g.count as f64;
                    let res = if g.incremental_mean {
                        g.mean + g.c_mean
                    } else {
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
            AggOp::Stdvar => {
                if g.has_float {
                    let n = g.floats.len() as f64;
                    let var = if g.floats.iter().any(|v| v.is_nan() || v.is_infinite()) {
                        f64::NAN
                    } else {
                        ((g.aux + g.c_aux) / n).max(0.0)
                    };
                    out.push(Sample {
                        metric: g.labels,
                        ts,
                        sample_ts: ts,
                        value: SampleValue::Float(var),
                    });
                }
            }
            AggOp::Stddev => {
                if g.has_float {
                    let n = g.floats.len() as f64;
                    let std = if g.floats.iter().any(|v| v.is_nan() || v.is_infinite()) {
                        f64::NAN
                    } else {
                        ((g.aux + g.c_aux) / n).max(0.0).sqrt()
                    };
                    out.push(Sample {
                        metric: g.labels,
                        ts,
                        sample_ts: ts,
                        value: SampleValue::Float(std),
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
        }
    }
    Ok(out)
}

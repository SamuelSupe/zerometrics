//! Classic & native histogram PromQL functions (`histogram_count/sum/avg/stddev/stdvar/fraction/quantile`).
use crate::{
    histogram::{
        FloatHistogram, QuantileNanInfo, classic_bucket_fraction, classic_bucket_quantile,
    },
    value::{Annotations, Labels, Sample, SampleValue, format_go_g, go_quote_bytes},
};
use anyhow::{Result, bail};
use hashbrown::HashMap;

pub(crate) fn hist_scalar_fn(
    input: Vec<Sample>,
    ts: i64,
    f: impl Fn(&FloatHistogram) -> f64,
) -> Vec<Sample> {
    let mut out = Vec::with_capacity(input.len());
    for s in input {
        if let SampleValue::Histogram(h) = s.value {
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(f(&h)),
            });
        }
    }
    out
}

pub(crate) fn eval_histogram_fraction(
    lower: f64,
    upper: f64,
    input: Vec<Sample>,
    ts: i64,
    vec_pos: usize,
    annos: &mut Annotations,
) -> Result<Vec<Sample>> {
    let mut native_out: HashMap<Labels, (Sample, bool)> = HashMap::new();
    let mut classic_groups: HashMap<Labels, Vec<(f64, f64)>> = HashMap::new();
    let mut seen_le_str: HashMap<(Labels, String), ()> = HashMap::new();
    let mut order: Vec<Labels> = Vec::new();
    for s in input {
        match s.value {
            SampleValue::Histogram(h) => {
                let key = s.metric.drop_name();
                if native_out.contains_key(&key) {
                    bail!("vector cannot contain metrics with the same labelset");
                }
                let (val, has_nan) = h.fraction(lower, upper);
                native_out.insert(
                    key.clone(),
                    (
                        Sample {
                            metric: key,
                            ts,
                            sample_ts: ts,
                            value: SampleValue::Float(val),
                        },
                        has_nan,
                    ),
                );
            }
            SampleValue::Float(v) => {
                let le_str = s.metric.get("le").to_owned();
                let Ok(bound) = parse_le(&le_str) else {
                    annos.warn_at(
                        format!(
                            "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                            go_quote_bytes(le_str.as_bytes())
                        ),
                        vec_pos,
                    );
                    continue;
                };
                if bound.is_nan() {
                    annos.warn_at(
                        format!(
                            "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                            go_quote_bytes(le_str.as_bytes())
                        ),
                        vec_pos,
                    );
                    continue;
                }
                let mut key = s.metric.drop_name();
                key.del("le");
                if seen_le_str.insert((key.clone(), le_str), ()).is_some() {
                    bail!("vector cannot contain metrics with the same labelset");
                }
                if !classic_groups.contains_key(&key) {
                    order.push(key.clone());
                }
                classic_groups.entry(key).or_default().push((bound, v));
            }
        }
    }
    let mut out = Vec::new();
    for (key, (sample, has_nan)) in native_out {
        if classic_groups.contains_key(&key) {
            classic_groups.remove(&key);
            annos.warn_at(
                "PromQL warning: vector contains a mix of classic and native histograms",
                vec_pos,
            );
            continue;
        }
        if has_nan {
            annos.info_at(
                "PromQL info: input to histogram_fraction has NaN observations, which are excluded from all fractions",
                vec_pos,
            );
        }
        out.push(sample);
    }
    for key in order {
        let Some(mut buckets) = classic_groups.remove(&key) else {
            continue;
        };
        let val = classic_bucket_fraction(lower, upper, &mut buckets);
        out.push(Sample {
            metric: key,
            ts,
            sample_ts: ts,
            value: SampleValue::Float(val),
        });
    }
    Ok(out)
}

pub(crate) fn eval_histogram_quantile(
    q: f64,
    input: Vec<Sample>,
    ts: i64,
    q_pos: usize,
    vec_pos: usize,
    annos: &mut Annotations,
) -> Result<Vec<Sample>> {
    if q.is_nan() || !(0.0..=1.0).contains(&q) {
        annos.warn_at(
            format!(
                "PromQL warning: quantile value should be between 0 and 1, got {}",
                format_go_g(q)
            ),
            q_pos,
        );
    }
    let mut native_out: HashMap<Labels, (Sample, QuantileNanInfo)> = HashMap::new();
    let mut classic_groups: HashMap<Labels, Vec<(f64, f64)>> = HashMap::new();
    let mut seen_le_str: HashMap<(Labels, String), ()> = HashMap::new();
    let mut order: Vec<Labels> = Vec::new();
    for s in input {
        match s.value {
            SampleValue::Histogram(h) => {
                let key = s.metric.drop_name();
                if native_out.contains_key(&key) {
                    bail!("vector cannot contain metrics with the same labelset");
                }
                let (val, nan_info) = h.quantile(q);
                native_out.insert(
                    key.clone(),
                    (
                        Sample {
                            metric: key,
                            ts,
                            sample_ts: ts,
                            value: SampleValue::Float(val),
                        },
                        nan_info,
                    ),
                );
            }
            SampleValue::Float(v) => {
                let le_str = s.metric.get("le").to_owned();
                let Ok(bound) = parse_le(&le_str) else {
                    annos.warn_at(
                        format!(
                            "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                            go_quote_bytes(le_str.as_bytes())
                        ),
                        vec_pos,
                    );
                    continue;
                };
                if bound.is_nan() {
                    annos.warn_at(
                        format!(
                            "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                            go_quote_bytes(le_str.as_bytes())
                        ),
                        vec_pos,
                    );
                    continue;
                }
                let mut key = s.metric.drop_name();
                key.del("le");
                if seen_le_str.insert((key.clone(), le_str), ()).is_some() {
                    bail!("vector cannot contain metrics with the same labelset");
                }
                if !classic_groups.contains_key(&key) {
                    order.push(key.clone());
                }
                classic_groups.entry(key).or_default().push((bound, v));
            }
        }
    }
    let mut out = Vec::new();
    for (key, (sample, nan_info)) in native_out {
        if classic_groups.contains_key(&key) {
            classic_groups.remove(&key);
            annos.warn_at(
                "PromQL warning: vector contains a mix of classic and native histograms",
                vec_pos,
            );
            continue;
        }
        match nan_info {
            QuantileNanInfo::NanResult => annos.info_at(
                "PromQL info: input to histogram_quantile has NaN observations, result is NaN",
                vec_pos,
            ),
            QuantileNanInfo::NanSkew => annos.info_at(
                "PromQL info: input to histogram_quantile has NaN observations, result is skewed higher",
                vec_pos,
            ),
            QuantileNanInfo::None => {}
        }
        out.push(sample);
    }
    for key in order {
        let Some(mut buckets) = classic_groups.remove(&key) else {
            continue;
        };
        let (val, mono_fix) = classic_bucket_quantile(q, &mut buckets);
        if let Some(fix) = mono_fix {
            annos.add_mono_fix(vec_pos, ts, fix.min_bucket, fix.max_bucket, fix.max_diff);
        }
        out.push(Sample {
            metric: key,
            ts,
            sample_ts: ts,
            value: SampleValue::Float(val),
        });
    }
    Ok(out)
}

pub(crate) fn parse_le(s: &str) -> Result<f64, std::num::ParseFloatError> {
    match s {
        "+Inf" | "Inf" | "+inf" | "inf" => Ok(f64::INFINITY),
        "-Inf" | "-inf" => Ok(f64::NEG_INFINITY),
        _ => s.parse::<f64>(),
    }
}

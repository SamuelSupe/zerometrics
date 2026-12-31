//! All 68 enabled Prometheus 3.17.0 PromQL built-in functions (range functions,
//! anchored/smoothed/ST-based rate/increase/delta, math, trig, calendar, labels, histograms).
use crate::{
    aggregators::{calc_quantile, kahan_add},
    ast::{Expr, MatrixSelector, StartOrEnd, VectorSelector},
    histogram::{
        CounterResetHint, FloatHistogram, QuantileNanInfo, classic_bucket_fraction,
        classic_bucket_quantile,
    },
    matcher::{MatchOp, Matcher},
    value::{
        Annotations, FPoint, HPoint, Labels, Sample, SampleValue, Series, format_go_g,
        go_quote_bytes,
    },
};
use anyhow::{Result, bail};
use chrono::{Datelike, TimeZone, Timelike, Utc};
use hashbrown::HashMap;
use regex::Regex;

pub enum FuncArg {
    Vector(Vec<Sample>),
    Matrix(Vec<Series>),
    Scalar(f64),
    String(String),
}

pub enum FuncOut {
    Vector(Vec<Sample>),
    Scalar(f64),
}

pub struct FuncContext<'a> {
    pub expr_text: &'a str,
    pub ts: i64,
    pub start_ms: i64,
    pub end_ms: i64,
    pub lookback_ms: i64,
    pub use_start_timestamps: bool,
    pub is_range: bool,
    pub call_pos: usize,
    pub raw_args: &'a [Expr],
    pub annos: &'a mut Annotations,
}

fn maybe_warn_not_counter(arg: &Expr, metric: &Labels, annos: &mut Annotations) {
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
    annos.info_at(
        format!(
            "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {}",
            go_quote_bytes(name.as_bytes())
        ),
        pos,
    );
}

fn as_vec(arg: FuncArg) -> Vec<Sample> {
    match arg {
        FuncArg::Vector(v) => v,
        _ => Vec::new(),
    }
}
fn as_mat(arg: FuncArg) -> Vec<Series> {
    match arg {
        FuncArg::Matrix(m) => m,
        _ => Vec::new(),
    }
}
fn as_scalar(arg: FuncArg) -> f64 {
    match arg {
        FuncArg::Scalar(s) => s,
        _ => f64::NAN,
    }
}
fn as_str(arg: FuncArg) -> String {
    match arg {
        FuncArg::String(s) => s,
        _ => String::new(),
    }
}

fn unwrap_matrix_meta(
    expr: &Expr,
    ts: i64,
    start_ms: i64,
    end_ms: i64,
) -> Option<(i64, i64, bool, bool)> {
    let mut e = expr;
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    let resolve = |t: Option<i64>, soe: Option<StartOrEnd>| match (t, soe) {
        (Some(v), _) => v,
        (None, Some(StartOrEnd::Start)) => start_ms,
        (None, Some(StartOrEnd::End)) => end_ms,
        (None, None) => ts,
    };
    match e {
        Expr::MatrixSelector(MatrixSelector {
            vector:
                VectorSelector {
                    offset_ms,
                    timestamp_ms,
                    start_or_end,
                    anchored,
                    smoothed,
                    ..
                },
            range_ms,
            ..
        }) => {
            let range_end = resolve(*timestamp_ms, *start_or_end).saturating_sub(*offset_ms);
            Some((*range_ms, range_end, *anchored, *smoothed))
        }
        Expr::Subquery(sq) => {
            let range_end = resolve(sq.timestamp_ms, sq.start_or_end).saturating_sub(sq.offset_ms);
            Some((sq.range_ms, range_end, false, false))
        }
        _ => None,
    }
}

pub fn eval_function(name: &str, args: Vec<FuncArg>, ctx: &mut FuncContext<'_>) -> Result<FuncOut> {
    let mut iter = args.into_iter();
    let mut next_arg = || iter.next().unwrap();
    match name {
        // --- Simple math vector -> vector (drop __name__) ---
        "abs" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::abs,
        ))),
        "ceil" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::ceil,
        ))),
        "floor" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::floor,
        ))),
        "exp" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::exp,
        ))),
        "ln" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::ln,
        ))),
        "log2" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::log2,
        ))),
        "log10" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::log10,
        ))),
        "sqrt" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::sqrt,
        ))),
        "sgn" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            |v| {
                if v.is_nan() {
                    f64::NAN
                } else if v > 0.0 {
                    1.0
                } else if v < 0.0 {
                    -1.0
                } else {
                    0.0
                }
            },
        ))),
        "deg" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            |v| v * (180.0 / std::f64::consts::PI),
        ))),
        "rad" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            |v| v * (std::f64::consts::PI / 180.0),
        ))),
        "sin" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::sin,
        ))),
        "cos" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::cos,
        ))),
        "tan" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::tan,
        ))),
        "asin" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::asin,
        ))),
        "acos" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::acos,
        ))),
        "atan" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::atan,
        ))),
        "sinh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::sinh,
        ))),
        "cosh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::cosh,
        ))),
        "tanh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::tanh,
        ))),
        "asinh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::asinh,
        ))),
        "acosh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::acosh,
        ))),
        "atanh" => Ok(FuncOut::Vector(simple_float_fn(
            as_vec(next_arg()),
            ctx.ts,
            f64::atanh,
        ))),

        "pi" => Ok(FuncOut::Scalar(std::f64::consts::PI)),
        "time" => Ok(FuncOut::Scalar((ctx.ts as f64) / 1000.0)),
        "vector" => {
            let s = as_scalar(next_arg());
            Ok(FuncOut::Vector(vec![Sample {
                metric: Labels::empty(),
                ts: ctx.ts,
                sample_ts: ctx.ts,
                value: SampleValue::Float(s),
            }]))
        }
        "scalar" => {
            let v = as_vec(next_arg());
            let mut found = None;
            for s in v {
                if let Some(f) = s.value.as_float() {
                    if found.is_some() {
                        return Ok(FuncOut::Scalar(f64::NAN));
                    }
                    found = Some(f);
                }
            }
            Ok(FuncOut::Scalar(found.unwrap_or(f64::NAN)))
        }
        "timestamp" => {
            let v = as_vec(next_arg());
            let mut out = Vec::with_capacity(v.len());
            for s in v {
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float((s.sample_ts as f64) / 1000.0),
                });
            }
            Ok(FuncOut::Vector(out))
        }

        // --- Rounding & Clamping ---
        "round" => {
            let v = as_vec(next_arg());
            let to_nearest = iter.next().map(as_scalar).unwrap_or(1.0);
            let inv = 1.0 / to_nearest;
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                // Prometheus `round`: ties round toward +Inf: `math.Floor(x*inv + 0.5) / inv`
                if x.is_nan() || x.is_infinite() || to_nearest == 0.0 {
                    x
                } else {
                    (x * inv + 0.5).floor() / inv
                }
            })))
        }
        "clamp" => {
            let v = as_vec(next_arg());
            let min_v = as_scalar(next_arg());
            let max_v = as_scalar(next_arg());
            if max_v < min_v {
                return Ok(FuncOut::Vector(Vec::new()));
            }
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                if min_v.is_nan() || max_v.is_nan() {
                    f64::NAN
                } else if x < min_v {
                    min_v
                } else if x > max_v {
                    max_v
                } else {
                    x
                }
            })))
        }
        "clamp_min" => {
            let v = as_vec(next_arg());
            let min_v = as_scalar(next_arg());
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                if min_v.is_nan() {
                    f64::NAN
                } else if x < min_v {
                    min_v
                } else {
                    x
                }
            })))
        }
        "clamp_max" => {
            let v = as_vec(next_arg());
            let max_v = as_scalar(next_arg());
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                if max_v.is_nan() {
                    f64::NAN
                } else if x > max_v {
                    max_v
                } else {
                    x
                }
            })))
        }

        // --- Sorting (preserves __name__, skips histograms like Prometheus `filterFloats`) ---
        "sort" | "sort_desc" => {
            if ctx.is_range {
                ctx.annos.warn_at(
                    "PromQL warning: sort is ineffective for range queries since results are always ordered by labels",
                    ctx.call_pos,
                );
            }
            let mut v: Vec<Sample> = as_vec(next_arg())
                .into_iter()
                .filter(|s| s.value.as_float().is_some())
                .collect();
            let desc = name == "sort_desc";
            v.sort_by(|a, b| {
                let va = a.value.as_float().unwrap_or(f64::NAN);
                let vb = b.value.as_float().unwrap_or(f64::NAN);
                match (va.is_nan(), vb.is_nan()) {
                    (true, true) => a.metric.cmp(&b.metric),
                    (true, false) => std::cmp::Ordering::Greater,
                    (false, true) => std::cmp::Ordering::Less,
                    (false, false) => {
                        let ord = if desc {
                            vb.total_cmp(&va)
                        } else {
                            va.total_cmp(&vb)
                        };
                        ord.then_with(|| a.metric.cmp(&b.metric))
                    }
                }
            });
            for s in &mut v {
                s.ts = ctx.ts;
            }
            Ok(FuncOut::Vector(v))
        }

        // --- Calendar functions ---
        "day_of_month" | "day_of_week" | "day_of_year" | "days_in_month" | "hour" | "minute"
        | "month" | "year" => {
            let input = match iter.next() {
                None => vec![Sample {
                    metric: Labels::empty(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float((ctx.ts as f64) / 1000.0),
                }],
                Some(a) => as_vec(a),
            };
            let mut out = Vec::with_capacity(input.len());
            for s in input {
                let Some(v) = s.value.as_float() else {
                    continue;
                };
                let res = if !v.is_finite() {
                    f64::NAN
                } else {
                    let secs = v.floor() as i64;
                    match Utc.timestamp_opt(secs, 0).single() {
                        Some(dt) => match name {
                            "day_of_month" => dt.day() as f64,
                            "day_of_week" => dt.weekday().num_days_from_sunday() as f64,
                            "day_of_year" => dt.ordinal() as f64,
                            "days_in_month" => days_in_month(dt.year(), dt.month()) as f64,
                            "hour" => dt.hour() as f64,
                            "minute" => dt.minute() as f64,
                            "month" => dt.month() as f64,
                            "year" => dt.year() as f64,
                            _ => unreachable!(),
                        },
                        None => f64::NAN,
                    }
                };
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(res),
                });
            }
            Ok(FuncOut::Vector(out))
        }

        // --- Absent ---
        "absent" => {
            let v = as_vec(next_arg());
            if !v.is_empty() {
                return Ok(FuncOut::Vector(Vec::new()));
            }
            Ok(FuncOut::Vector(vec![Sample {
                metric: absent_labels(ctx.raw_args.first()),
                ts: ctx.ts,
                sample_ts: ctx.ts,
                value: SampleValue::Float(1.0),
            }]))
        }
        "absent_over_time" => {
            let m = as_mat(next_arg());
            if !m.is_empty() {
                return Ok(FuncOut::Vector(Vec::new()));
            }
            Ok(FuncOut::Vector(vec![Sample {
                metric: absent_labels(ctx.raw_args.first()),
                ts: ctx.ts,
                sample_ts: ctx.ts,
                value: SampleValue::Float(1.0),
            }]))
        }

        // --- Label manipulation ---
        "label_replace" => {
            let v = as_vec(next_arg());
            let dst = as_str(next_arg());
            let repl = as_str(next_arg());
            let src = as_str(next_arg());
            let regex_str = as_str(next_arg());
            let anchored = format!(r"\A(?s:{regex_str})\z");
            let re = Regex::new(&anchored).map_err(|_| {
                anyhow::anyhow!("invalid regular expression in label_replace(): {regex_str}")
            })?;
            if dst.is_empty() || dst.contains('\u{FFFD}') {
                bail!("invalid destination label name in label_replace(): {dst}");
            }
            // Convert Go `$1` / `${1}` replacement syntax for Rust regex::Captures::expand.
            let mut out = Vec::with_capacity(v.len());
            for mut s in v {
                let src_val = s.metric.get(&src).to_owned();
                if let Some(caps) = re.captures(&src_val) {
                    let expanded = expand_go_replacement(&repl, &caps);
                    s.metric.set(dst.clone(), expanded);
                }
                s.ts = ctx.ts;
                out.push(s);
            }
            Ok(FuncOut::Vector(out))
        }
        "label_join" => {
            let v = as_vec(next_arg());
            let dst = as_str(next_arg());
            let sep = as_str(next_arg());
            let src_labels: Vec<String> = iter.map(as_str).collect();
            if dst.is_empty() || dst.contains('\u{FFFD}') {
                bail!("invalid destination label name in label_join(): {dst}");
            }
            let mut out = Vec::with_capacity(v.len());
            for mut s in v {
                let joined = src_labels
                    .iter()
                    .map(|l| s.metric.get(l))
                    .collect::<Vec<_>>()
                    .join(&sep);
                s.metric.set(dst.clone(), joined);
                s.ts = ctx.ts;
                out.push(s);
            }
            Ok(FuncOut::Vector(out))
        }

        // --- Range rate/increase/delta/irate/idelta ---
        "rate" | "increase" | "delta" => {
            let m = as_mat(next_arg());
            let is_counter = name != "delta";
            let is_rate = name == "rate";
            let (range_ms, range_end, anchored, smoothed) =
                unwrap_matrix_meta(&ctx.raw_args[0], ctx.ts, ctx.start_ms, ctx.end_ms)
                    .unwrap_or((0, ctx.ts, false, false));
            Ok(FuncOut::Vector(eval_extrapolated_rate(
                m,
                &ctx.raw_args[0],
                ctx.ts,
                range_ms,
                range_end,
                ctx.lookback_ms,
                is_counter,
                is_rate,
                anchored,
                smoothed,
                ctx.use_start_timestamps,
                ctx.annos,
            )))
        }
        "irate" | "idelta" => {
            let m = as_mat(next_arg());
            let is_rate = name == "irate";
            Ok(FuncOut::Vector(eval_instant_rate(
                m,
                &ctx.raw_args[0],
                ctx.ts,
                is_rate,
                ctx.annos,
            )))
        }
        "deriv" => {
            let m = as_mat(next_arg());
            Ok(FuncOut::Vector(eval_linear_regression(
                m,
                ctx.ts,
                None,
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }
        "predict_linear" => {
            let m = as_mat(next_arg());
            let t = as_scalar(next_arg());
            Ok(FuncOut::Vector(eval_linear_regression(
                m,
                ctx.ts,
                Some(t),
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }
        "resets" => {
            let m = as_mat(next_arg());
            let (range_ms, range_end, anchored, _) =
                unwrap_matrix_meta(&ctx.raw_args[0], ctx.ts, ctx.start_ms, ctx.end_ms)
                    .unwrap_or((0, ctx.ts, false, false));
            let range_start = range_end - range_ms;
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                if s.is_empty() {
                    continue;
                }
                let Some((fi, hi)) =
                    pick_first_sample_indices(&s, range_start, ctx.lookback_ms, anchored)
                else {
                    continue;
                };
                let resets = count_resets_series(&s, fi, hi, ctx.use_start_timestamps);
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(resets as f64),
                });
            }
            Ok(FuncOut::Vector(out))
        }
        "changes" => {
            let m = as_mat(next_arg());
            let (range_ms, range_end, anchored, _) =
                unwrap_matrix_meta(&ctx.raw_args[0], ctx.ts, ctx.start_ms, ctx.end_ms)
                    .unwrap_or((0, ctx.ts, false, false));
            let range_start = range_end - range_ms;
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                if s.is_empty() {
                    continue;
                }
                let Some((fi, hi)) =
                    pick_first_sample_indices(&s, range_start, ctx.lookback_ms, anchored)
                else {
                    continue;
                };
                let changes = count_changes_series(&s, fi, hi);
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(changes as f64),
                });
            }
            Ok(FuncOut::Vector(out))
        }

        // --- *_over_time functions ---
        "count_over_time" => {
            let m = as_mat(next_arg());
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                let n = s.floats.len() + s.histograms.len();
                if n > 0 {
                    out.push(Sample {
                        metric: s.metric.drop_name(),
                        ts: ctx.ts,
                        sample_ts: ctx.ts,
                        value: SampleValue::Float(n as f64),
                    });
                }
            }
            Ok(FuncOut::Vector(out))
        }
        "present_over_time" => {
            let m = as_mat(next_arg());
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                if !s.is_empty() {
                    out.push(Sample {
                        metric: s.metric.drop_name(),
                        ts: ctx.ts,
                        sample_ts: ctx.ts,
                        value: SampleValue::Float(1.0),
                    });
                }
            }
            Ok(FuncOut::Vector(out))
        }
        "last_over_time" | "first_over_time" => {
            let m = as_mat(next_arg());
            let is_last = name == "last_over_time";
            let mut out = Vec::with_capacity(m.len());
            for s in m {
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
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: chosen,
                });
            }
            Ok(FuncOut::Vector(out))
        }
        "min_over_time" | "max_over_time" => {
            let m = as_mat(next_arg());
            let arg_pos = ctx.raw_args[0].pos();
            let is_max = name == "max_over_time";
            let mut out = Vec::with_capacity(m.len());
            let mut bits_buf = Vec::new();
            for s in m {
                if s.floats.is_empty() {
                    continue;
                }
                if !s.histograms.is_empty() {
                    let mname = s.metric.get("__name__");
                    ctx.annos.info_at(
                        format!(
                            "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                            go_quote_bytes(mname.as_bytes())
                        ),
                        arg_pos,
                    );
                }
                let best = if s.floats.len() >= 32 && zm_core::kernel::enabled() {
                    bits_buf.clear();
                    bits_buf.extend(s.floats.iter().map(|p| p.val.to_bits()));
                    if let Some(ff) = zm_core::kernel::float_flags(&bits_buf)
                        && ff.vector_extrema
                    {
                        if is_max {
                            zm_core::kernel::extreme::<true>(&bits_buf)
                        } else {
                            zm_core::kernel::extreme::<false>(&bits_buf)
                        }
                    } else {
                        let mut b = s.floats[0].val;
                        for p in &s.floats[1..] {
                            if b.is_nan() || (is_max && p.val > b) || (!is_max && p.val < b) {
                                b = p.val;
                            }
                        }
                        b
                    }
                } else {
                    let mut b = s.floats[0].val;
                    for p in &s.floats[1..] {
                        if b.is_nan() || (is_max && p.val > b) || (!is_max && p.val < b) {
                            b = p.val;
                        }
                    }
                    b
                };
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(best),
                });
            }
            Ok(FuncOut::Vector(out))
        }
        "sum_over_time" | "avg_over_time" => {
            let m = as_mat(next_arg());
            let arg_pos = ctx.raw_args[0].pos();
            let is_avg = name == "avg_over_time";
            let mut out = Vec::with_capacity(m.len());
            // 0-ULP bit-exact 4-series lockstep NEON Kahan summation for groups of 4 equal-length float series.
            let mut precomputed: Vec<Option<(f64, f64)>> = vec![None; m.len()];
            if m.len() >= 4 && zm_core::kernel::enabled() {
                let mut by_len: HashMap<usize, Vec<usize>> = HashMap::new();
                for (idx, s) in m.iter().enumerate() {
                    if s.histograms.is_empty() && s.floats.len() >= 4 {
                        by_len.entry(s.floats.len()).or_default().push(idx);
                    }
                }
                for indices in by_len.values() {
                    for chunk in indices.as_chunks::<4>().0 {
                        let res = zm_core::kernel::promql::kahan_sum4(
                            FPoint::as_point24_slice(&m[chunk[0]].floats),
                            FPoint::as_point24_slice(&m[chunk[1]].floats),
                            FPoint::as_point24_slice(&m[chunk[2]].floats),
                            FPoint::as_point24_slice(&m[chunk[3]].floats),
                        );
                        for (k, &si) in chunk.iter().enumerate() {
                            precomputed[si] = res[k];
                        }
                    }
                }
            }
            for (series_idx, s) in m.into_iter().enumerate() {
                if !s.floats.is_empty() && !s.histograms.is_empty() {
                    let mname = s.metric.get("__name__");
                    ctx.annos.warn_at(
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
                        let mut sum = s.floats[0].val;
                        let mut c = 0.0;
                        let mut incremental = false;
                        let mut mean = sum;
                        for (idx, p) in s.floats.iter().enumerate().skip(1) {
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
                            let n = s.floats.len() as f64;
                            sum / n + c / n
                        }
                    } else {
                        let mut sum = s.floats[0].val;
                        let mut c = 0.0;
                        for p in &s.floats[1..] {
                            kahan_add(&mut sum, &mut c, p.val);
                        }
                        sum + c
                    };
                    out.push(Sample {
                        metric: s.metric.drop_name(),
                        ts: ctx.ts,
                        sample_ts: ctx.ts,
                        value: SampleValue::Float(v),
                    });
                } else if !s.histograms.is_empty() {
                    let mname = s.metric.get("__name__").to_owned();
                    let mut acc = crate::histogram::HistAccumulator::new(
                        s.histograms[0].hist.clone(),
                        is_avg,
                    );
                    let mut ok = true;
                    for hp in &s.histograms[1..] {
                        if acc.add(&hp.hist).is_err() {
                            ctx.annos.warn_at(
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
                            ctx.annos.warn_at(
                                "PromQL warning: conflicting counter resets during histogram aggregation",
                                arg_pos,
                            );
                        }
                        if acc.reconciled() {
                            ctx.annos.info_at(
                                "PromQL info: mismatched custom buckets were reconciled during aggregation",
                                arg_pos,
                            );
                        }
                        out.push(Sample {
                            metric: s.metric.drop_name(),
                            ts: ctx.ts,
                            sample_ts: ctx.ts,
                            value: SampleValue::Histogram(Box::new(acc.finish())),
                        });
                    }
                }
            }
            Ok(FuncOut::Vector(out))
        }
        "stddev_over_time" | "stdvar_over_time" => {
            let m = as_mat(next_arg());
            let arg_pos = ctx.raw_args[0].pos();
            let is_dev = name == "stddev_over_time";
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                if s.floats.is_empty() {
                    continue;
                }
                if !s.histograms.is_empty() {
                    let mname = s.metric.get("__name__");
                    ctx.annos.info_at(
                        format!(
                            "PromQL info: ignored histograms in a range containing both floats and histograms for metric name {}",
                            go_quote_bytes(mname.as_bytes())
                        ),
                        arg_pos,
                    );
                }
                let mut mean = s.floats[0].val;
                let mut c_mean = 0.0;
                let mut aux = 0.0;
                let mut c_aux = 0.0;
                let mut invalid = mean.is_nan() || mean.is_infinite();
                for (i, p) in s.floats.iter().enumerate().skip(1) {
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
                let v = if invalid {
                    f64::NAN
                } else {
                    let var = ((aux + c_aux) / (s.floats.len() as f64)).max(0.0);
                    if is_dev { var.sqrt() } else { var }
                };
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(v),
                });
            }
            Ok(FuncOut::Vector(out))
        }
        "quantile_over_time" => {
            let q = as_scalar(next_arg());
            let m = as_mat(next_arg());
            let q_pos = ctx.raw_args[0].pos();
            let mut out = Vec::with_capacity(m.len());
            for s in m {
                if q.is_nan() || !(0.0..=1.0).contains(&q) {
                    ctx.annos.warn_at(
                        format!(
                            "PromQL warning: quantile value should be between 0 and 1, got {}",
                            format_go_g(q)
                        ),
                        q_pos,
                    );
                }
                if !s.histograms.is_empty() && !s.floats.is_empty() {
                    let mname = s.metric.get("__name__");
                    ctx.annos.info_at(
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
                    ts: ctx.ts,
                    sample_ts: ctx.ts,
                    value: SampleValue::Float(v),
                });
            }
            Ok(FuncOut::Vector(out))
        }

        // --- Histogram functions ---
        "histogram_count" => {
            let v = as_vec(next_arg());
            Ok(FuncOut::Vector(hist_scalar_fn(v, ctx.ts, |h| h.count)))
        }
        "histogram_sum" => {
            let v = as_vec(next_arg());
            Ok(FuncOut::Vector(hist_scalar_fn(v, ctx.ts, |h| h.sum)))
        }
        "histogram_avg" => {
            let v = as_vec(next_arg());
            Ok(FuncOut::Vector(hist_scalar_fn(
                v,
                ctx.ts,
                FloatHistogram::avg,
            )))
        }
        "histogram_stddev" => {
            let v = as_vec(next_arg());
            Ok(FuncOut::Vector(hist_scalar_fn(
                v,
                ctx.ts,
                FloatHistogram::stddev,
            )))
        }
        "histogram_stdvar" => {
            let v = as_vec(next_arg());
            Ok(FuncOut::Vector(hist_scalar_fn(
                v,
                ctx.ts,
                FloatHistogram::stdvar,
            )))
        }
        "histogram_fraction" => {
            let lower = as_scalar(next_arg());
            let upper = as_scalar(next_arg());
            let v = as_vec(next_arg());
            let vec_pos = ctx.raw_args[2].pos();
            Ok(FuncOut::Vector(eval_histogram_fraction(
                lower, upper, v, ctx.ts, vec_pos, ctx.annos,
            )?))
        }
        "histogram_quantile" => {
            let q = as_scalar(next_arg());
            let v = as_vec(next_arg());
            let q_pos = ctx.raw_args[0].pos();
            let vec_pos = ctx.raw_args[1].pos();
            Ok(FuncOut::Vector(eval_histogram_quantile(
                q, v, ctx.ts, q_pos, vec_pos, ctx.annos,
            )?))
        }
        _ => bail!("unimplemented function {name:?}"),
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

fn is_st_reset(st1: i64, t1: i64, st2: i64, t2: i64) -> bool {
    st2 > 0 && st2 != st1 && st2 > t1 && st2 <= t2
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

fn simple_float_fn(input: Vec<Sample>, ts: i64, f: impl Fn(f64) -> f64) -> Vec<Sample> {
    let mut out = Vec::with_capacity(input.len());
    for s in input {
        if let SampleValue::Float(v) = s.value {
            out.push(Sample {
                metric: s.metric.drop_name(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(f(v)),
            });
        }
    }
    out
}

fn hist_scalar_fn(input: Vec<Sample>, ts: i64, f: impl Fn(&FloatHistogram) -> f64) -> Vec<Sample> {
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

fn eval_histogram_fraction(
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

fn eval_histogram_quantile(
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

fn parse_le(s: &str) -> Result<f64, std::num::ParseFloatError> {
    match s {
        "+Inf" | "Inf" | "+inf" | "inf" => Ok(f64::INFINITY),
        "-Inf" | "-inf" => Ok(f64::NEG_INFINITY),
        _ => s.parse::<f64>(),
    }
}

fn days_in_month(year: i32, month: u32) -> u32 {
    let next_year = if month == 12 { year + 1 } else { year };
    let next_month = if month == 12 { 1 } else { month + 1 };
    let first_cur = chrono::NaiveDate::from_ymd_opt(year, month, 1).unwrap();
    let first_next = chrono::NaiveDate::from_ymd_opt(next_year, next_month, 1).unwrap();
    (first_next - first_cur).num_days() as u32
}

fn absent_labels(expr: Option<&Expr>) -> Labels {
    let Some(mut e) = expr else {
        return Labels::empty();
    };
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    let matchers: &[Matcher] = match e {
        Expr::VectorSelector(vs) => &vs.matchers,
        Expr::MatrixSelector(ms) => &ms.vector.matchers,
        _ => return Labels::empty(),
    };
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for m in matchers {
        *counts.entry(m.name.as_str()).or_default() += 1;
    }
    let mut pairs = Vec::new();
    for m in matchers {
        if m.op == MatchOp::Equal as u8
            && !matches!(m.name.as_str(), "__name__" | "__type__" | "__unit__")
            && !m.value.is_empty()
            && counts[m.name.as_str()] == 1
        {
            pairs.push((m.name.clone(), m.value.clone()));
        }
    }
    Labels::from_pairs(pairs)
}

fn expand_go_replacement(template: &str, caps: &regex::Captures<'_>) -> String {
    let mut out = String::new();
    let bytes = template.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                out.push('$');
                i += 2;
                continue;
            }
            if i + 1 < bytes.len()
                && bytes[i + 1] == b'{'
                && let Some(close) = template[i + 2..].find('}')
            {
                let name = &template[i + 2..i + 2 + close];
                if let Ok(idx) = name.parse::<usize>() {
                    if let Some(m) = caps.get(idx) {
                        out.push_str(m.as_str());
                    }
                } else if let Some(m) = caps.name(name) {
                    out.push_str(m.as_str());
                }
                i = i + 2 + close + 1;
                continue;
            }
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            if end > start {
                let name = &template[start..end];
                if let Ok(idx) = name.parse::<usize>() {
                    if let Some(m) = caps.get(idx) {
                        out.push_str(m.as_str());
                    }
                } else if let Some(m) = caps.name(name) {
                    out.push_str(m.as_str());
                }
                i = end;
                continue;
            }
        }
        let ch = template[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Prometheus 3.17.0 `extrapolatedRate` + `extendedRate` (anchored/smoothed) + ST start timestamps.
#[allow(clippy::too_many_arguments)]
fn eval_extrapolated_rate(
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
    let arg_pos = raw_arg.pos();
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
                    range_start,
                    range_end,
                    is_counter,
                    is_rate,
                    use_st,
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

fn standard_float_rate(
    floats: &[FPoint],
    range_start: i64,
    range_end: i64,
    is_counter: bool,
    is_rate: bool,
    use_st: bool,
) -> Option<f64> {
    if floats.is_empty() {
        return None;
    }
    let first = floats[0];
    let last = *floats.last().unwrap();
    let num_samples_minus_one = floats.len() - 1;

    let mut result_value = last.val - first.val;
    if is_counter {
        for i in 0..num_samples_minus_one {
            let prev = floats[i];
            let curr = floats[i + 1];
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
fn extended_float_rate(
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
    let lookback_start = range_start - lookback_ms;
    let st_of = |i: usize| if use_st { f[i].st } else { 0 };
    let is_st_reset_after = |t: i64, st: i64, dp_t: i64| st > 0 && st > t && st <= dp_t;
    let interp = |p1_t: i64, p1_v: f64, p2_t: i64, p2_v: f64, t: i64| {
        let y1 = if is_counter && p2_v < p1_v { 0.0 } else { p1_v };
        y1 + (p2_v - y1) * ((t - p1_t) as f64) / ((p2_t - p1_t) as f64)
    };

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

    // pickOrInterpolateLeft
    let (left, left_st) = {
        let mut p1 = f[first_idx];
        let st1 = st_of(first_idx);
        let mut ret_st = if st1 > range_start { 0 } else { st1 };
        if p1.ts == range_start {
            (p1.val, st1)
        } else if p1.ts > range_start {
            if !is_counter || !is_st_reset_after(lookback_start, st1, p1.ts) {
                (p1.val, ret_st)
            } else if is_st_reset_after(range_start, st1, p1.ts) {
                (0.0, ret_st)
            } else if smoothed {
                (interp(st1, 0.0, p1.ts, p1.val, range_start), ret_st)
            } else {
                (0.0, ret_st)
            }
        } else {
            let mut p2 = f[first_idx + 1];
            let st2 = st_of(first_idx + 1);
            if is_counter {
                if is_st_reset_after(range_start, st2, p2.ts) {
                    p2.ts = st2;
                    p2.val = 0.0;
                } else if is_st_reset(st1, p1.ts, st2, p2.ts) {
                    p1.ts = st2;
                    p1.val = 0.0;
                    ret_st = st2;
                }
            }
            if smoothed {
                (interp(p1.ts, p1.val, p2.ts, p2.val, range_start), ret_st)
            } else {
                (p1.val, ret_st)
            }
        }
    };

    // pickOrInterpolateRight
    let (right, right_st) = {
        let mut p2 = f[last_idx];
        let st2 = st_of(last_idx);
        let mut ret_st = if st2 > range_end { 0 } else { st2 };
        if p2.ts <= range_end {
            (p2.val, ret_st)
        } else if last_idx == 0 {
            if !is_counter || !is_st_reset_after(lookback_start, st2, p2.ts) {
                (p2.val, ret_st)
            } else if is_st_reset_after(range_end, st2, p2.ts) {
                (0.0, ret_st)
            } else if smoothed {
                (interp(st2, 0.0, p2.ts, p2.val, range_end), ret_st)
            } else {
                (0.0, ret_st)
            }
        } else {
            let mut p1 = f[last_idx - 1];
            let st1 = st_of(last_idx - 1);
            if is_counter {
                if is_st_reset_after(range_end, st2, p2.ts) {
                    p2.ts = st2;
                    p2.val = 0.0;
                    ret_st = st1;
                } else if is_st_reset(st1, p1.ts, st2, p2.ts) {
                    p1.ts = st2;
                    p1.val = 0.0;
                }
            }
            if smoothed {
                (interp(p1.ts, p1.val, p2.ts, p2.val, range_end), ret_st)
            } else {
                (p1.val, ret_st)
            }
        }
    };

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

pub(crate) fn interpolate_histograms(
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
                    Some(c) => match c.add(prev) {
                        Ok((reconciled, _)) => {
                            if reconciled {
                                annos.info_at(
                                    "PromQL info: mismatched custom buckets were reconciled during addition",
                                    arg_pos,
                                );
                            }
                        }
                        Err(_) => return None,
                    },
                    None => correction = Some(prev.clone()),
                }
            }
            prev = &hp.hist;
        }
        if right.detect_reset(prev) {
            match &mut correction {
                Some(c) => match c.add(prev) {
                    Ok((reconciled, _)) => {
                        if reconciled {
                            annos.info_at(
                                "PromQL info: mismatched custom buckets were reconciled during addition",
                                arg_pos,
                            );
                        }
                    }
                    Err(_) => return None,
                },
                None => correction = Some(prev.clone()),
            }
        }
        if let Some(corr) = correction {
            match result.add(&corr) {
                Ok((reconciled, _)) => {
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during addition",
                            arg_pos,
                        );
                    }
                }
                Err(_) => return None,
            }
        }
    }
    if is_rate {
        result.div(((range_end - range_start) as f64) / 1000.0);
    }
    result.counter_reset_hint = CounterResetHint::GaugeType;
    result.compact();
    Some(result)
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
            let start_i = if reset_at_first { 1 } else { 0 };
            for i in start_i..num_samples_minus_one {
                if histograms[i + 1].hist.detect_reset(&histograms[i].hist)
                    || (use_st
                        && is_st_reset(
                            histograms[i].st,
                            histograms[i].ts,
                            histograms[i + 1].st,
                            histograms[i + 1].ts,
                        ))
                {
                    match h.add(&histograms[i].hist) {
                        Ok((reconciled, _)) => {
                            if reconciled {
                                annos.info_at(
                                    "PromQL info: mismatched custom buckets were reconciled during addition",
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
        if num_samples_minus_one > 0 {
            let _ = acc.add(&first.hist);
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

fn eval_instant_rate(
    matrix: Vec<Series>,
    raw_arg: &Expr,
    ts: i64,
    is_rate: bool,
    annos: &mut Annotations,
) -> Vec<Sample> {
    let arg_pos = raw_arg.pos();
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        let metric_name = s.metric.get("__name__").to_owned();
        // Inspect the last two samples across floats and histograms by timestamp!
        let f_len = s.floats.len();
        let h_len = s.histograms.len();
        let total = f_len + h_len;
        if total < 2 {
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
            // If a float sits between prev_h and last, it's a mixed type pair -> skip.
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
            if is_rate && last.hist.detect_reset(&prev.hist) {
                // Counter reset: keep last.hist as the delta
            } else {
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
                let dt = ((last.ts - prev.ts) as f64) / 1000.0;
                h.div(dt);
            }
            h.counter_reset_hint = CounterResetHint::GaugeType;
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
            let mut v = if is_rate && last.val < prev.val {
                last.val
            } else {
                last.val - prev.val
            };
            if is_rate {
                let dt = ((last.ts - prev.ts) as f64) / 1000.0;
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

fn eval_linear_regression(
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
        let intercept_time = s.floats[0].ts;
        let n = s.floats.len() as f64;
        let init_y = s.floats[0].val;
        let const_val = s.floats[1..].iter().all(|p| p.val == init_y);
        let (sum_x, sum_y, sum_xy, sum_x2) = if const_val {
            (0.0, init_y * n, 0.0, 0.0)
        } else {
            zm_core::kernel::promql::linear_regression(
                FPoint::as_point24_slice(&s.floats),
                intercept_time,
            )
        };
        let cov_xy = sum_xy - sum_x * sum_y / n;
        let var_x = sum_x2 - sum_x * sum_x / n;
        let slope = if const_val { 0.0 } else { cov_xy / var_x };
        let val = if let Some(t) = predict_secs {
            let intercept = if const_val {
                init_y
            } else {
                sum_y / n - slope * sum_x / n
            };
            let dt = ((ts - intercept_time) as f64) / 1000.0;
            slope * (t + dt) + intercept
        } else {
            slope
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

/// Reusable per-series scratch buffers for zero-allocation borrowed range evaluation.
#[derive(Default)]
pub(crate) struct BorrowedRangeScratch {
    bits: Vec<u64>,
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

/// Zero-copy, zero-label-clone range function evaluation over a borrowed pure-float window `&[FPoint]`.
/// Preserves exact Prometheus 3.17.0 floating-point rounding and annotations.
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
        "deriv" | "predict_linear" => {
            if floats.len() < 2 {
                return None;
            }
            let intercept_time = floats[0].ts;
            let n = floats.len() as f64;
            let init_y = floats[0].val;
            let const_val = floats[1..].iter().all(|p| p.val == init_y);
            let (sum_x, sum_y, sum_xy, sum_x2) = if const_val {
                (0.0, init_y * n, 0.0, 0.0)
            } else {
                zm_core::kernel::promql::linear_regression(
                    FPoint::as_point24_slice(floats),
                    intercept_time,
                )
            };
            let cov_xy = sum_xy - sum_x * sum_y / n;
            let var_x = sum_x2 - sum_x * sum_x / n;
            let slope = if const_val { 0.0 } else { cov_xy / var_x };
            if func == "predict_linear" {
                let t = scalar_arg.map_or(f64::NAN, |(v, _)| v);
                let intercept = if const_val {
                    init_y
                } else {
                    sum_y / n - slope * sum_x / n
                };
                let dt = ((ts - intercept_time) as f64) / 1000.0;
                Some(slope * (t + dt) + intercept)
            } else {
                Some(slope)
            }
        }
        "stddev_over_time" | "stdvar_over_time" => {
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
                Some(f64::NAN)
            } else {
                let var = ((aux + c_aux) / (floats.len() as f64)).max(0.0);
                Some(if func == "stddev_over_time" {
                    var.sqrt()
                } else {
                    var
                })
            }
        }
        "min_over_time" | "max_over_time" => {
            let is_max = func == "max_over_time";
            if floats.len() >= 32 && zm_core::kernel::enabled() {
                scratch.bits.clear();
                scratch.bits.extend(floats.iter().map(|p| p.val.to_bits()));
                if let Some(ff) = zm_core::kernel::float_flags(&scratch.bits)
                    && ff.vector_extrema
                {
                    return Some(if is_max {
                        zm_core::kernel::extreme::<true>(&scratch.bits)
                    } else {
                        zm_core::kernel::extreme::<false>(&scratch.bits)
                    });
                }
            }
            let mut b = floats[0].val;
            for p in &floats[1..] {
                if b.is_nan() || (is_max && p.val > b) || (!is_max && p.val < b) {
                    b = p.val;
                }
            }
            Some(b)
        }
        "sum_over_time" => {
            let mut sum = floats[0].val;
            let mut c = 0.0;
            for p in &floats[1..] {
                kahan_add(&mut sum, &mut c, p.val);
            }
            Some(sum + c)
        }
        "avg_over_time" => {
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
                Some(mean + c)
            } else {
                let n = floats.len() as f64;
                Some(sum / n + c / n)
            }
        }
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
                standard_float_rate(floats, range_start, range_end, is_counter, is_rate, use_st)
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
            let is_rate = func == "irate";
            let mut v = if is_rate && last.val < prev.val {
                last.val
            } else {
                last.val - prev.val
            };
            if is_rate {
                let dt = ((last.ts - prev.ts) as f64) / 1000.0;
                v /= dt;
            }
            Some(v)
        }
        "resets" => {
            let start_i = if anchored {
                let first = floats
                    .partition_point(|p| p.ts <= range_start)
                    .saturating_sub(1);
                if floats[first].ts <= range_start
                    && floats[first].ts < range_start.saturating_sub(lookback_ms)
                {
                    let next = first + 1;
                    if next >= floats.len() {
                        return None;
                    }
                    next
                } else {
                    first
                }
            } else {
                0
            };
            let slice = &floats[start_i..];
            if slice.is_empty() {
                return None;
            }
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
            let start_i = if anchored {
                let first = floats
                    .partition_point(|p| p.ts <= range_start)
                    .saturating_sub(1);
                if floats[first].ts <= range_start
                    && floats[first].ts < range_start.saturating_sub(lookback_ms)
                {
                    let next = first + 1;
                    if next >= floats.len() {
                        return None;
                    }
                    next
                } else {
                    first
                }
            } else {
                0
            };
            let slice = &floats[start_i..];
            if slice.is_empty() {
                return None;
            }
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

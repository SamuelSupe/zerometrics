//! All 68 enabled Prometheus 3.17.0 PromQL built-in functions (range functions,
//! anchored/smoothed/ST-based rate/increase/delta, math, trig, calendar, labels, histograms).
mod histogram;
mod over_time;
mod rate;

pub(crate) use histogram::parse_le;
pub use over_time::{BorrowedRangeScratch, eval_window_float_slice};
pub use rate::interpolate_histograms as interpolate_histograms_pub;
pub(crate) use rate::{
    interpolate_histograms, maybe_warn_not_counter_name, pick_or_interpolate_left,
    pick_or_interpolate_right,
};

use crate::{
    ast::{Expr, MatrixSelector, StartOrEnd, VectorSelector},
    histogram::FloatHistogram,
    matcher::{MatchOp, Matcher, normalize_re2_pattern},
    value::{Annotations, Labels, Sample, SampleValue, Series},
};
use anyhow::{Result, bail};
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

pub(crate) fn as_vec(arg: FuncArg) -> Vec<Sample> {
    match arg {
        FuncArg::Vector(v) => v,
        _ => Vec::new(),
    }
}

pub(crate) fn as_mat(arg: FuncArg) -> Vec<Series> {
    match arg {
        FuncArg::Matrix(m) => m,
        _ => Vec::new(),
    }
}

pub(crate) fn as_scalar(arg: FuncArg) -> f64 {
    match arg {
        FuncArg::Scalar(s) => s,
        _ => f64::NAN,
    }
}

pub(crate) fn as_str(arg: FuncArg) -> String {
    match arg {
        FuncArg::String(s) => s,
        _ => String::new(),
    }
}

pub(crate) fn raw_string_bytes(expr: Option<&Expr>) -> Option<&[u8]> {
    let mut e = expr?;
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    match e {
        Expr::StringLiteral(_, raw, _) => Some(raw.as_slice()),
        _ => None,
    }
}

pub(crate) fn is_valid_utf8_label_name(s: &str, raw: Option<&[u8]>) -> bool {
    if s.is_empty() {
        return false;
    }
    match raw {
        Some(bytes) => std::str::from_utf8(bytes).is_ok(),
        None => !s.contains('\u{FFFD}'),
    }
}

/// Go `math.Max` semantics: `+Inf` wins over `NaN`; `NaN` propagates; `+0.0` wins over `-0.0`.
#[inline]
pub(crate) fn go_max(x: f64, y: f64) -> f64 {
    if (x.is_infinite() && x.is_sign_positive()) || (y.is_infinite() && y.is_sign_positive()) {
        return f64::INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { y } else { x };
    }
    if x > y { x } else { y }
}

/// Go `math.Min` semantics: `-Inf` wins over `NaN`; `NaN` propagates; `-0.0` wins over `+0.0`.
#[inline]
pub(crate) fn go_min(x: f64, y: f64) -> f64 {
    if (x.is_infinite() && x.is_sign_negative()) || (y.is_infinite() && y.is_sign_negative()) {
        return f64::NEG_INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { x } else { y };
    }
    if x < y { x } else { y }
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
                if v < 0.0 {
                    -1.0
                } else if v > 0.0 {
                    1.0
                } else {
                    v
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
                (x * inv + 0.5).floor() / inv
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
                go_max(min_v, go_min(max_v, x))
            })))
        }
        "clamp_min" => {
            let v = as_vec(next_arg());
            let min_v = as_scalar(next_arg());
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                go_max(min_v, go_min(f64::INFINITY, x))
            })))
        }
        "clamp_max" => {
            let v = as_vec(next_arg());
            let max_v = as_scalar(next_arg());
            Ok(FuncOut::Vector(simple_float_fn(v, ctx.ts, |x| {
                go_max(f64::NEG_INFINITY, go_min(max_v, x))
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
        | "month" | "year" => eval_calendar(name, iter.next(), ctx.ts),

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
            let normalized = normalize_re2_pattern(&regex_str);
            let re = Regex::new(&normalized).map_err(|_| {
                anyhow::anyhow!("invalid regular expression in label_replace(): {regex_str}")
            })?;
            if !is_valid_utf8_label_name(&dst, raw_string_bytes(ctx.raw_args.get(1))) {
                bail!("invalid destination label name in label_replace(): {dst}");
            }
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
            for (i, src) in src_labels.iter().enumerate() {
                if !is_valid_utf8_label_name(src, raw_string_bytes(ctx.raw_args.get(3 + i))) {
                    bail!("invalid source label name in label_join(): {src}");
                }
            }
            if !is_valid_utf8_label_name(&dst, raw_string_bytes(ctx.raw_args.get(1))) {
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

        // --- Range rate/increase/delta/irate/idelta/resets/changes ---
        "rate" | "increase" | "delta" => {
            let m = as_mat(next_arg());
            let is_counter = name != "delta";
            let is_rate = name == "rate";
            let (range_ms, range_end, anchored, smoothed) =
                unwrap_matrix_meta(&ctx.raw_args[0], ctx.ts, ctx.start_ms, ctx.end_ms)
                    .unwrap_or((0, ctx.ts, false, false));
            Ok(FuncOut::Vector(rate::eval_extrapolated_rate(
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
            Ok(FuncOut::Vector(rate::eval_instant_rate(
                m,
                &ctx.raw_args[0],
                ctx.ts,
                is_rate,
                ctx.use_start_timestamps,
                ctx.annos,
            )))
        }
        "deriv" => {
            let m = as_mat(next_arg());
            Ok(FuncOut::Vector(over_time::eval_linear_regression(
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
            Ok(FuncOut::Vector(over_time::eval_linear_regression(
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
            Ok(FuncOut::Vector(rate::eval_resets(
                m,
                ctx.ts,
                range_end - range_ms,
                ctx.lookback_ms,
                anchored,
                ctx.use_start_timestamps,
            )))
        }
        "changes" => {
            let m = as_mat(next_arg());
            let (range_ms, range_end, anchored, _) =
                unwrap_matrix_meta(&ctx.raw_args[0], ctx.ts, ctx.start_ms, ctx.end_ms)
                    .unwrap_or((0, ctx.ts, false, false));
            Ok(FuncOut::Vector(rate::eval_changes(
                m,
                ctx.ts,
                range_end - range_ms,
                ctx.lookback_ms,
                anchored,
            )))
        }

        // --- *_over_time functions ---
        "count_over_time" => Ok(FuncOut::Vector(over_time::eval_count_over_time(
            as_mat(next_arg()),
            ctx.ts,
        ))),
        "present_over_time" => Ok(FuncOut::Vector(over_time::eval_present_over_time(
            as_mat(next_arg()),
            ctx.ts,
        ))),
        "last_over_time" | "first_over_time" => {
            Ok(FuncOut::Vector(over_time::eval_first_last_over_time(
                as_mat(next_arg()),
                ctx.ts,
                name == "last_over_time",
            )))
        }
        "min_over_time" | "max_over_time" => {
            Ok(FuncOut::Vector(over_time::eval_min_max_over_time(
                as_mat(next_arg()),
                ctx.ts,
                name == "max_over_time",
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }
        "sum_over_time" | "avg_over_time" => {
            Ok(FuncOut::Vector(over_time::eval_sum_avg_over_time(
                as_mat(next_arg()),
                ctx.ts,
                name == "avg_over_time",
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }
        "stddev_over_time" | "stdvar_over_time" => {
            Ok(FuncOut::Vector(over_time::eval_stddev_var_over_time(
                as_mat(next_arg()),
                ctx.ts,
                name == "stddev_over_time",
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }
        "quantile_over_time" => {
            let q = as_scalar(next_arg());
            let m = as_mat(next_arg());
            Ok(FuncOut::Vector(over_time::eval_quantile_over_time(
                q,
                m,
                ctx.ts,
                ctx.raw_args[0].pos(),
                ctx.annos,
            )))
        }

        // --- Histogram functions ---
        "histogram_count" => Ok(FuncOut::Vector(histogram::hist_scalar_fn(
            as_vec(next_arg()),
            ctx.ts,
            |h| h.count,
        ))),
        "histogram_sum" => Ok(FuncOut::Vector(histogram::hist_scalar_fn(
            as_vec(next_arg()),
            ctx.ts,
            |h| h.sum,
        ))),
        "histogram_avg" => Ok(FuncOut::Vector(histogram::hist_scalar_fn(
            as_vec(next_arg()),
            ctx.ts,
            FloatHistogram::avg,
        ))),
        "histogram_stddev" => Ok(FuncOut::Vector(histogram::hist_scalar_fn(
            as_vec(next_arg()),
            ctx.ts,
            FloatHistogram::stddev,
        ))),
        "histogram_stdvar" => Ok(FuncOut::Vector(histogram::hist_scalar_fn(
            as_vec(next_arg()),
            ctx.ts,
            FloatHistogram::stdvar,
        ))),
        "histogram_fraction" => {
            let lower = as_scalar(next_arg());
            let upper = as_scalar(next_arg());
            let v = as_vec(next_arg());
            let vec_pos = ctx.raw_args[2].pos();
            Ok(FuncOut::Vector(histogram::eval_histogram_fraction(
                lower, upper, v, ctx.ts, vec_pos, ctx.annos,
            )?))
        }
        "histogram_quantile" => {
            let q = as_scalar(next_arg());
            let v = as_vec(next_arg());
            let q_pos = ctx.raw_args[0].pos();
            let vec_pos = ctx.raw_args[1].pos();
            Ok(FuncOut::Vector(histogram::eval_histogram_quantile(
                q, v, ctx.ts, q_pos, vec_pos, ctx.annos,
            )?))
        }
        _ => bail!("unimplemented function {name:?}"),
    }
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

/// Panic-free proleptic Gregorian calendar computation matching Go `time.Unix(secs, 0).UTC()`
/// across the full `i64` second domain (including extreme timestamps and non-finite inputs).
fn eval_calendar(name: &str, arg: Option<FuncArg>, ts: i64) -> Result<FuncOut> {
    match arg {
        None => {
            let secs = ts.div_euclid(1000);
            Ok(FuncOut::Vector(vec![Sample {
                metric: Labels::empty(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(calendar_field_from_unix_secs(name, secs)),
            }]))
        }
        Some(a) => {
            let input = as_vec(a);
            let mut out = Vec::with_capacity(input.len());
            for s in input {
                let Some(v) = s.value.as_float() else {
                    continue;
                };
                // Go executes `time.Unix(int64(math.Floor(v)), 0).UTC()`.
                let secs = v.floor() as i64;
                out.push(Sample {
                    metric: s.metric.drop_name(),
                    ts,
                    sample_ts: ts,
                    value: SampleValue::Float(calendar_field_from_unix_secs(name, secs)),
                });
            }
            Ok(FuncOut::Vector(out))
        }
    }
}

pub(crate) fn calendar_field_from_unix_secs(name: &str, secs: i64) -> f64 {
    // Go `time.Unix(math.MinInt64, 0)` wraps `uint64(sec) + unixToInternal + internalToAbsolute`
    // to 1 second past `math.MaxInt64` (292277026596-12-04 15:30:08 UTC).
    let secs_i128 = if secs == i64::MIN {
        i128::from(i64::MAX) + 1
    } else {
        i128::from(secs)
    };
    let days = secs_i128.div_euclid(86_400);
    let rem = secs_i128.rem_euclid(86_400) as u32;
    let (year, month, day) = civil_from_days(days);
    let leap = (year % 4 == 0) && (year % 100 != 0 || year % 400 == 0);
    match name {
        "day_of_month" => day as f64,
        "day_of_week" => (days + 4).rem_euclid(7) as f64,
        "day_of_year" => {
            const CUM: [u32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
            let doy = CUM[(month - 1) as usize] + day + u32::from(leap && month > 2);
            doy as f64
        }
        "days_in_month" => {
            let dim = match month {
                1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
                4 | 6 | 9 | 11 => 30,
                2 => {
                    if leap {
                        29
                    } else {
                        28
                    }
                }
                _ => 30,
            };
            dim as f64
        }
        "hour" => (rem / 3600) as f64,
        "minute" => ((rem % 3600) / 60) as f64,
        "month" => month as f64,
        "year" => year as f64,
        _ => f64::NAN,
    }
}

/// Howard Hinnant's proleptic Gregorian algorithm (days since 1970-01-01 -> `(year, 1..=12, 1..=31)`).
fn civil_from_days(days: i128) -> (i128, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i128) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if m <= 2 { y + 1 } else { y };
    (year, m, d)
}

/// Matches Prometheus `createLabelsForAbsentFunction` (including outer paren stripping
/// from `PreprocessExpr` and exact `has` map semantics).
pub(crate) fn absent_labels(expr: Option<&Expr>) -> Labels {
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
    let mut has: HashMap<&str, bool> = HashMap::with_capacity(matchers.len());
    let mut labels = Labels::empty();
    for m in matchers {
        if matches!(m.name.as_str(), "__name__" | "__type__" | "__unit__") {
            continue;
        }
        if m.op == MatchOp::Equal as u8 && !has.get(m.name.as_str()).copied().unwrap_or(false) {
            labels.set(m.name.clone(), m.value.clone());
            has.insert(m.name.as_str(), true);
        } else {
            labels.del(&m.name);
            has.insert(m.name.as_str(), true);
        }
    }
    labels
}

pub(crate) fn expand_go_replacement(template: &str, caps: &regex::Captures<'_>) -> String {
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
                && close > 0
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

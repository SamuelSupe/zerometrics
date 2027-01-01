//! Built-in PromQL slice-level range kernels and pure helpers.
mod over_time;
mod rate;

pub use over_time::{
    BorrowedRangeScratch, SeriesWindowOut, WinCtx, eval_series_window_slice,
    eval_window_mixed_slice, linear_regression_points,
};
pub use rate::interpolate_histograms as interpolate_histograms_pub;
pub(crate) use rate::{maybe_warn_not_counter_name, pick_or_interpolate_edge};

use crate::{
    ast::Expr,
    eval::unwrap_parens,
    matcher::{MatchOp, Matcher},
    value::Labels,
};
use hashbrown::HashMap;

pub(crate) fn raw_string_bytes(expr: Option<&Expr>) -> Option<&[u8]> {
    match unwrap_parens(expr?) {
        Expr::StringLiteral(_, raw, _) => Some(raw.as_slice()),
        _ => None,
    }
}

pub(crate) fn is_valid_utf8_label_name(s: &str, raw: Option<&[u8]>) -> bool {
    !s.is_empty() && raw.map_or(!s.contains('\u{FFFD}'), |b| std::str::from_utf8(b).is_ok())
}

#[inline]
pub(crate) fn go_min_max(x: f64, y: f64, is_max: bool) -> f64 {
    let dom = if is_max {
        f64::INFINITY
    } else {
        f64::NEG_INFINITY
    };
    if x == dom || y == dom {
        dom
    } else if x.is_nan() || y.is_nan() {
        f64::NAN
    } else if x == 0.0 && y == 0.0 {
        if is_max ^ x.is_sign_negative() { x } else { y }
    } else if (is_max && x > y) || (!is_max && x < y) {
        x
    } else {
        y
    }
}

pub(crate) fn calendar_field_from_unix_secs(name: &str, secs: i64) -> f64 {
    let s128 = if secs == i64::MIN {
        i128::from(i64::MAX) + 1
    } else {
        i128::from(secs)
    };
    let (days, rem) = (s128.div_euclid(86_400), s128.rem_euclid(86_400) as u32);
    let z = days + 719_468;
    let (era, doe) = (z.div_euclid(146_097), z.rem_euclid(146_097) as u64);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = (yoe as i128) + era * 400 + i128::from(month <= 2);
    let leap = (year % 4 == 0) && (year % 100 != 0 || year % 400 == 0);
    const CUM: [u32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    match name {
        "day_of_month" => day as f64,
        "day_of_week" => (days + 4).rem_euclid(7) as f64,
        "day_of_year" => (CUM[(month - 1) as usize] + day + u32::from(leap && month > 2)) as f64,
        "days_in_month" => match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31.0,
            2 => {
                if leap {
                    29.0
                } else {
                    28.0
                }
            }
            _ => 30.0,
        },
        "hour" => (rem / 3600) as f64,
        "minute" => ((rem % 3600) / 60) as f64,
        "month" => month as f64,
        "year" => year as f64,
        _ => f64::NAN,
    }
}

pub(crate) fn absent_labels(expr: Option<&Expr>) -> Labels {
    let Some(e) = expr.map(unwrap_parens) else {
        return Labels::empty();
    };
    let matchers: &[Matcher] = match e {
        Expr::VectorSelector(vs) => &vs.matchers,
        Expr::MatrixSelector(ms) => &ms.vector.matchers,
        _ => return Labels::empty(),
    };
    let mut seen = HashMap::<&str, bool>::with_capacity(matchers.len());
    let mut labels = Labels::empty();
    for m in matchers {
        if matches!(m.name.as_str(), "__name__" | "__type__" | "__unit__") {
            continue;
        }
        let first = !seen.insert(m.name.as_str(), true).unwrap_or(false);
        labels.set(
            m.name.clone(),
            if first && m.op == MatchOp::Equal as u8 {
                &m.value
            } else {
                ""
            },
        );
    }
    labels
}

pub(crate) fn expand_go_replacement(template: &str, caps: &regex::Captures<'_>) -> String {
    let (mut out, bytes, mut i) = (String::new(), template.as_bytes(), 0);
    let push_cap = |out: &mut String, name: &str| {
        let m = name
            .parse::<usize>()
            .ok()
            .and_then(|idx| caps.get(idx))
            .or_else(|| caps.name(name));
        if let Some(m) = m {
            out.push_str(m.as_str());
        }
    };
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if bytes.get(i + 1) == Some(&b'$') {
                out.push('$');
                i += 2;
                continue;
            }
            if bytes.get(i + 1) == Some(&b'{')
                && let Some(close) = template[i + 2..].find('}')
                && close > 0
            {
                push_cap(&mut out, &template[i + 2..i + 2 + close]);
                i += close + 3;
                continue;
            }
            let end = bytes[i + 1..]
                .iter()
                .position(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
                .map_or(bytes.len(), |off| i + 1 + off);
            if end > i + 1 {
                push_cap(&mut out, &template[i + 1..end]);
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

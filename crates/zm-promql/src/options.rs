//! Prometheus 3.17.0 HTTP query parameter parser (timestamps, durations, options).
use crate::aggregators::MAX_INT64_F64;
use anyhow::{Result, anyhow, bail, ensure};
use chrono::DateTime;
use std::collections::BTreeMap;

pub const SAMPLE_LIMIT: usize = 50_000_000;
pub const DEFAULT_LOOKBACK_MS: i64 = 5 * 60 * 1000;
pub const DEFAULT_TIMEOUT_MS: i64 = 2 * 60 * 1000;
pub const DEFAULT_SUBQUERY_STEP_MS: i64 = 60 * 1000;
const NS_MS: i128 = 1_000_000;
const NS_S: i128 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct EvalParams {
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ns: i64,
    pub lookback_ns: i64,
    pub timeout_ns: i64,
    pub limit: i64,
    /// -1 = unset, 0 = false, 1 = true
    pub use_start: i64,
}
pub fn parse_prometheus_duration_ns(s: &str) -> Result<i64> {
    let (bad, b) = (
        || anyhow!("cannot parse {s:?} to a valid duration"),
        s.as_bytes(),
    );
    match b {
        [] => return Err(bad()),
        b"0" => return Ok(0),
        _ => {}
    }
    let (mut i, mut total, mut prev) = (0, 0i128, u8::MAX);
    while i < b.len() {
        let d0 = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        let u0 = i;
        while b.get(i).is_some_and(u8::is_ascii_alphabetic) {
            i += 1;
        }
        if u0 == d0 || u0 >= b.len() {
            return Err(bad());
        }
        let n: i128 = s[d0..u0].parse().map_err(|_| bad())?;
        let (rank, mul): (u8, i128) = match &s[u0..i] {
            "y" => (6, 365 * 86_400 * NS_S),
            "w" => (5, 7 * 86_400 * NS_S),
            "d" => (4, 86_400 * NS_S),
            "h" => (3, 3_600 * NS_S),
            "m" => (2, 60 * NS_S),
            "s" => (1, NS_S),
            "ms" => (0, NS_MS),
            _ => return Err(bad()),
        };
        match n.checked_mul(mul).and_then(|x| total.checked_add(x)) {
            Some(v) if rank < prev && v <= i64::MAX as i128 => (total, prev) = (v, rank),
            _ => return Err(bad()),
        }
    }
    Ok(total as i64)
}
pub fn parse_http_duration_ns(s: &str) -> Result<i64> {
    if let Some(sec) = parse_go_float(s) {
        let ns = sec * 1e9;
        if !(-MAX_INT64_F64..MAX_INT64_F64).contains(&ns) {
            bail!("cannot parse {s:?} to a valid duration. It overflows int64");
        }
        return Ok(ns as i64);
    }
    parse_prometheus_duration_ns(s)
}
fn parse_go_float(s: &str) -> Option<f64> {
    let ok = !s.is_empty() && !s.contains('_') && !s.bytes().any(|b| b.is_ascii_whitespace());
    ok.then(|| s.parse().ok()).flatten()
}
pub fn parse_http_time_ns(s: &str) -> Result<i128> {
    if let Some(v) = parse_go_float(s).filter(|v| v.is_finite()) {
        let sec = v.trunc();
        ensure!(sec.abs() <= 9e15, "cannot parse {s:?} to a valid timestamp");
        return Ok((sec as i128) * NS_S + (((v - sec) * 1000.0).round() as i128) * NS_MS);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok((dt.timestamp() as i128) * NS_S + dt.timestamp_subsec_nanos() as i128);
    }
    match s {
        "-292273086-05-16T16:47:06Z" => Ok(-9_223_309_901_257_974_000_000_000),
        "292277025-08-18T07:12:54.999999999Z" => Ok(9_223_309_901_257_974_999_999_999),
        _ => bail!("cannot parse {s:?} to a valid timestamp"),
    }
}
fn parse_go_bool(s: &str) -> Result<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => bail!("strconv.ParseBool: parsing {s:?}: invalid syntax"),
    }
}
impl EvalParams {
    pub fn parse_http(p: &BTreeMap<&str, &str>, is_range: bool, now_ms: i64) -> Result<Self> {
        let get = |k| p.get(k).copied().filter(|v| !v.is_empty());
        let raw = |k| p.get(k).copied().unwrap_or("");
        let pe = |k| move |e: anyhow::Error| anyhow!("invalid parameter \"{k}\": {e}");
        let to_ms = |ns: i128| ns.div_euclid(NS_MS) as i64;
        let mut out = Self::default();
        (out.use_start, out.timeout_ns) = (-1, DEFAULT_TIMEOUT_MS * 1_000_000);
        if let Some(v) = get("limit") {
            let Ok(lim) = v.parse::<i64>() else {
                bail!("invalid parameter \"limit\": strconv.Atoi: parsing {v:?}: invalid syntax");
            };
            if lim < 0 {
                bail!("invalid parameter \"limit\": limit must be non-negative");
            }
            out.limit = lim;
        }
        if is_range {
            let s_ns = parse_http_time_ns(raw("start")).map_err(pe("start"))?;
            let e_ns = parse_http_time_ns(raw("end")).map_err(pe("end"))?;
            if e_ns < s_ns {
                bail!("invalid parameter \"end\": end timestamp must not be before start time");
            }
            let step = parse_http_duration_ns(raw("step")).map_err(pe("step"))?;
            if step <= 0 {
                bail!(
                    "invalid parameter \"step\": zero or negative query resolution step widths are not accepted. Try a positive integer"
                );
            }
            if (e_ns - s_ns) / (step as i128) > 11_000 {
                bail!(
                    "exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)"
                );
            }
            (out.start_ms, out.end_ms, out.step_ns) = (to_ms(s_ns), to_ms(e_ns), step);
        } else {
            let e_t = |e| pe("time")(anyhow!("invalid time value for 'time': {e}"));
            let ms = match get("time") {
                Some(v) => to_ms(parse_http_time_ns(v).map_err(e_t)?),
                None => now_ms,
            };
            (out.start_ms, out.end_ms) = (ms, ms);
        }
        if let Some(v) = get("timeout") {
            let d = parse_http_duration_ns(v).map_err(pe("timeout"))?;
            let s = d / 1_000_000_000;
            if d <= 0 {
                bail!("invalid parameter \"timeout\": timeout must be positive, got {s}s");
            }
            out.timeout_ns = out.timeout_ns.min(d);
        }
        if let Some(v) = get("lookback_delta") {
            let e_lb = |e| anyhow!("error parsing lookback delta duration: {e}");
            out.lookback_ns = parse_http_duration_ns(v).map_err(e_lb)?;
        }
        if let Some(v) = get("start_header") {
            let hdr = "error parsing X-Prometheus-Use-Start-Timestamps header";
            out.use_start = i64::from(parse_go_bool(v).map_err(|e| anyhow!("{hdr}: {e}"))?);
        }
        Ok(out)
    }
    pub fn effective_lookback_ms(&self) -> i64 {
        const D: i64 = DEFAULT_LOOKBACK_MS;
        let n = self.lookback_ns;
        if n > 0 { n / 1_000_000 } else { D }
    }
}

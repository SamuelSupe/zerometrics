//! Prometheus 3.17.0 HTTP query parameter parser (timestamps, durations, options).
use anyhow::{Result, bail};
use chrono::DateTime;
use std::collections::BTreeMap;

pub const SAMPLE_LIMIT: usize = 50_000_000;
pub const DEFAULT_LOOKBACK_MS: i64 = 5 * 60 * 1000;
pub const DEFAULT_TIMEOUT_MS: i64 = 2 * 60 * 1000;
pub const DEFAULT_SUBQUERY_STEP_MS: i64 = 60 * 1000;
const MAX_RESOLUTION_POINTS: i64 = 11_000;
/// Prometheus `web/api/v1/api.go` boundary RFC3339Nano timestamps (`MinTime` / `MaxTime`).
const MIN_TIME_FORMATTED: &str = "-292273086-05-16T16:47:06Z";
const MAX_TIME_FORMATTED: &str = "292277025-08-18T07:12:54.999999999Z";
const MIN_TIME_NS: i128 = -9_223_309_901_257_974_000_000_000;
const MAX_TIME_NS: i128 = 9_223_309_901_257_974_999_999_999;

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

/// Parse a Prometheus duration string (`1h30m`, `5ms`, `2y3w4d`) into nanoseconds.
/// Matches `github.com/prometheus/common/model.ParseDuration`.
pub fn parse_prometheus_duration_ns(s: &str) -> Result<i64> {
    if s.is_empty() {
        bail!("cannot parse {s:?} to a valid duration");
    }
    let bytes = s.as_bytes();
    if bytes == b"0" {
        return Ok(0);
    }
    let mut i = 0;
    let mut total: i128 = 0;
    let mut prev_unit_rank = u8::MAX;
    while i < bytes.len() {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == start || i >= bytes.len() {
            bail!("cannot parse {s:?} to a valid duration");
        }
        let n: i128 = s[start..i]
            .parse()
            .map_err(|_| anyhow::anyhow!("cannot parse {s:?} to a valid duration"))?;
        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = &s[unit_start..i];
        let (rank, mul_ns): (u8, i128) = match unit {
            "y" => (6, 365 * 24 * 3600 * 1_000_000_000),
            "w" => (5, 7 * 24 * 3600 * 1_000_000_000),
            "d" => (4, 24 * 3600 * 1_000_000_000),
            "h" => (3, 3600 * 1_000_000_000),
            "m" => (2, 60 * 1_000_000_000),
            "s" => (1, 1_000_000_000),
            "ms" => (0, 1_000_000),
            _ => bail!("cannot parse {s:?} to a valid duration"),
        };
        if rank >= prev_unit_rank {
            bail!("cannot parse {s:?} to a valid duration");
        }
        prev_unit_rank = rank;
        let part = n
            .checked_mul(mul_ns)
            .ok_or_else(|| anyhow::anyhow!("cannot parse {s:?} to a valid duration"))?;
        total = total
            .checked_add(part)
            .ok_or_else(|| anyhow::anyhow!("cannot parse {s:?} to a valid duration"))?;
        if total > i64::MAX as i128 {
            bail!("cannot parse {s:?} to a valid duration");
        }
    }
    Ok(total as i64)
}

/// Parse HTTP duration parameter: accepts decimal seconds or Prometheus duration syntax.
pub fn parse_http_duration_ns(s: &str) -> Result<i64> {
    if let Ok(sec) = parse_go_float(s) {
        let ns = sec * 1e9;
        // Match Go: !(ns >= float64(math.MinInt64) && ns < float64(math.MaxInt64))
        const MIN_F: f64 = -9223372036854775808.0; // -2^63
        const MAX_F: f64 = 9223372036854775808.0; // 2^63 (Go float64(math.MaxInt64))
        if !(MIN_F..MAX_F).contains(&ns) {
            bail!("cannot parse {s:?} to a valid duration. It overflows int64");
        }
        return Ok(ns as i64);
    }
    parse_prometheus_duration_ns(s)
}

/// Parse Go strconv.ParseFloat(s, 64) compatible numeric strings (rejects leading/trailing whitespace).
fn parse_go_float(s: &str) -> Result<f64, ()> {
    if s.is_empty() || s.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(());
    }
    // Reject Go's non-numeric words except standard inf/nan
    let lower = s.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity" | "nan"
    ) {
        return s.parse::<f64>().map_err(|_| ());
    }
    // Rust f64::parse rejects underscores? No, Rust f64::parse rejects underscores too.
    if s.contains('_') {
        return Err(());
    }
    s.parse::<f64>().map_err(|_| ())
}

/// Parse HTTP timestamp: float Unix seconds (rounded to nearest ms) or RFC3339Nano.
/// Returns (unix_ms, unix_ns_for_sub_ms_range_check).
pub fn parse_http_time_ns(s: &str) -> Result<i128> {
    if let Ok(v) = parse_go_float(s)
        && v.is_finite()
    {
        let sec = v.trunc();
        let frac = v - sec;
        // Match Go: time.Unix(int64(sec), int64(math.Round(part*1000))*1_000_000)
        // Guard against overflow when converting float to i64.
        if sec.abs() > 9e15 {
            bail!("cannot parse {s:?} to a valid timestamp");
        }
        let ms_part = (frac * 1000.0).round() as i128;
        let total_ns = (sec as i128) * 1_000_000_000 + ms_part * 1_000_000;
        return Ok(total_ns);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        let secs = dt.timestamp() as i128;
        let nanos = dt.timestamp_subsec_nanos() as i128;
        return Ok(secs * 1_000_000_000 + nanos);
    }
    match s {
        MIN_TIME_FORMATTED => Ok(MIN_TIME_NS),
        MAX_TIME_FORMATTED => Ok(MAX_TIME_NS),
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
        let mut out = Self {
            use_start: -1,
            timeout_ns: DEFAULT_TIMEOUT_MS * 1_000_000,
            ..Default::default()
        };
        if let Some(&v) = p.get("limit")
            && !v.is_empty()
        {
            let lim: i64 = v.parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid parameter \"limit\": strconv.Atoi: parsing {v:?}: invalid syntax"
                )
            })?;
            if lim < 0 {
                bail!("invalid parameter \"limit\": limit must be non-negative");
            }
            out.limit = lim;
        }
        if is_range {
            let start_s = p.get("start").copied().unwrap_or("");
            let end_s = p.get("end").copied().unwrap_or("");
            let step_s = p.get("step").copied().unwrap_or("");
            let start_ns = parse_http_time_ns(start_s)
                .map_err(|e| anyhow::anyhow!("invalid parameter \"start\": {e}"))?;
            let end_ns = parse_http_time_ns(end_s)
                .map_err(|e| anyhow::anyhow!("invalid parameter \"end\": {e}"))?;
            if end_ns < start_ns {
                bail!("invalid parameter \"end\": end timestamp must not be before start time");
            }
            let step_ns = parse_http_duration_ns(step_s)
                .map_err(|e| anyhow::anyhow!("invalid parameter \"step\": {e}"))?;
            if step_ns <= 0 {
                bail!(
                    "invalid parameter \"step\": zero or negative query resolution step widths are not accepted. Try a positive integer"
                );
            }
            let diff_ns = end_ns - start_ns;
            if diff_ns / (step_ns as i128) > MAX_RESOLUTION_POINTS as i128 {
                bail!(
                    "exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)"
                );
            }
            out.start_ms = start_ns.div_euclid(1_000_000) as i64;
            out.end_ms = end_ns.div_euclid(1_000_000) as i64;
            out.step_ns = step_ns;
        } else {
            let start_ms = if let Some(&v) = p.get("time")
                && !v.is_empty()
            {
                let ns = parse_http_time_ns(v).map_err(|e| {
                    anyhow::anyhow!(
                        "invalid parameter \"time\": invalid time value for 'time': {e}"
                    )
                })?;
                ns.div_euclid(1_000_000) as i64
            } else {
                now_ms
            };
            out.start_ms = start_ms;
            out.end_ms = start_ms;
        }
        if let Some(&v) = p.get("timeout")
            && !v.is_empty()
        {
            let d = parse_http_duration_ns(v)
                .map_err(|e| anyhow::anyhow!("invalid parameter \"timeout\": {e}"))?;
            if d <= 0 {
                bail!(
                    "invalid parameter \"timeout\": timeout must be positive, got {}s",
                    d / 1_000_000_000
                );
            }
            out.timeout_ns = out.timeout_ns.min(d);
        }
        if let Some(&v) = p.get("lookback_delta")
            && !v.is_empty()
        {
            let d = parse_http_duration_ns(v)
                .map_err(|e| anyhow::anyhow!("error parsing lookback delta duration: {e}"))?;
            out.lookback_ns = d;
        }
        if let Some(&v) = p.get("start_header")
            && !v.is_empty()
        {
            let b = parse_go_bool(v).map_err(|e| {
                anyhow::anyhow!("error parsing X-Prometheus-Use-Start-Timestamps header: {e}")
            })?;
            out.use_start = i64::from(b);
        }
        Ok(out)
    }

    pub fn effective_lookback_ms(&self) -> i64 {
        if self.lookback_ns > 0 {
            self.lookback_ns / 1_000_000
        } else {
            DEFAULT_LOOKBACK_MS
        }
    }
}

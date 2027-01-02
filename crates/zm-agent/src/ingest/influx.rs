//! InfluxDB Line Protocol v1 (`POST /write`) and v2 (`POST /api/v2/write`) push ingestion.
//!
//! Supports `precision=ns|us|u|ms|s`, Influx escaping (`\,`, `\ `, `\=`, `\"`, `\\`),
//! `i` (signed int), `u` (unsigned int), boolean, and float fields mapped to
//! `<measurement>_<field>`, gzip/zstd decompression, and strict DoS bounds.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, PushIngestHandle};
use crate::model::{AgentBatch, Label, SeriesSample, normalize_labels};
use anyhow::{Context, Result, bail, ensure};
use axum::body::Bytes;
use axum::extract::Query;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

/// Supported InfluxDB timestamp precision units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InfluxPrecision {
    #[default]
    Ns,
    Us,
    Ms,
    S,
}

impl InfluxPrecision {
    pub fn parse(raw: Option<&str>) -> Result<Self> {
        match raw.map(str::trim).unwrap_or("ns") {
            "" | "ns" | "n" => Ok(Self::Ns),
            "us" | "u" => Ok(Self::Us),
            "ms" => Ok(Self::Ms),
            "s" => Ok(Self::S),
            other => bail!("unsupported InfluxDB precision {other:?}"),
        }
    }

    pub fn to_ms(self, ts: i64) -> i64 {
        match self {
            Self::Ns => ts / 1_000_000,
            Self::Us => ts / 1_000,
            Self::Ms => ts,
            Self::S => ts.saturating_mul(1_000),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct InfluxQueryParams {
    pub precision: Option<String>,
    pub db: Option<String>,
    pub bucket: Option<String>,
    pub org: Option<String>,
}

/// Axum HTTP handler for `POST /write` and `POST /api/v2/write`.
pub async fn handle_influx_http(
    sink: PushIngestHandle,
    Query(params): Query<InfluxQueryParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let precision = match InfluxPrecision::parse(params.precision.as_deref()) {
        Ok(p) => p,
        Err(err) => {
            sink.record_error();
            return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
        }
    };
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok());
    let raw = match decompress_bounded(&body, ce, MAX_PUSH_BODY_BYTES) {
        Ok(b) => b,
        Err(err) => {
            sink.record_error();
            return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
        }
    };
    let Ok(text) = std::str::from_utf8(&raw) else {
        sink.record_error();
        return (StatusCode::BAD_REQUEST, "InfluxDB body is not valid UTF-8").into_response();
    };

    let mut extra_tags = Vec::new();
    if let Some(db) = params.db.filter(|s| !s.is_empty()) {
        extra_tags.push(Label::new("db", db));
    }
    if let Some(bucket) = params.bucket.filter(|s| !s.is_empty()) {
        extra_tags.push(Label::new("bucket", bucket));
    }
    if let Some(org) = params.org.filter(|s| !s.is_empty()) {
        extra_tags.push(Label::new("org", org));
    }

    match parse_influx_lines(text, precision, now_ms(), &extra_tags) {
        Ok(batch) => {
            sink.submit(batch);
            StatusCode::NO_CONTENT.into_response()
        }
        Err(err) => {
            sink.record_error();
            (
                StatusCode::BAD_REQUEST,
                format!("invalid InfluxDB line protocol: {err}"),
            )
                .into_response()
        }
    }
}

/// Zero-panic parser for InfluxDB Line Protocol payloads.
pub fn parse_influx_lines(
    text: &str,
    precision: InfluxPrecision,
    default_ts_ms: i64,
    extra_tags: &[Label],
) -> Result<AgentBatch> {
    let mut batch = AgentBatch::new();

    for (line_idx, raw_line) in text.split('\n').enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line).trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        parse_single_influx_line(line, precision, default_ts_ms, extra_tags, &mut batch)
            .with_context(|| format!("invalid InfluxDB line {}", line_idx + 1))?;
    }

    Ok(batch)
}

fn parse_single_influx_line(
    line: &str,
    precision: InfluxPrecision,
    default_ts_ms: i64,
    extra_tags: &[Label],
    batch: &mut AgentBatch,
) -> Result<()> {
    // 1. Split `<measurement>[,tags]` from `<fields> [timestamp]` at first unescaped space/tab.
    let (meas_and_tags, rest) = split_unescaped_ws(line)
        .context("InfluxDB line missing whitespace separating tags and fields")?;
    ensure!(!meas_and_tags.is_empty(), "empty InfluxDB measurement");

    let mut tag_parts = split_unescaped(meas_and_tags, ',');
    let raw_meas = tag_parts.next().context("missing measurement")?;
    let measurement = unescape_influx(raw_meas);
    ensure!(!measurement.is_empty(), "empty InfluxDB measurement");

    let mut base_labels: Vec<Label> = Vec::with_capacity(extra_tags.len() + 8);
    base_labels.extend(extra_tags.iter().cloned());
    for pair in tag_parts {
        if pair.is_empty() {
            continue;
        }
        let (rk, rv) = split_once_unescaped(pair, '=')
            .with_context(|| format!("invalid InfluxDB tag {pair:?}"))?;
        let k = unescape_influx(rk);
        let v = unescape_influx(rv);
        if !k.is_empty() && !v.is_empty() && k != "__name__" {
            base_labels.push(Label::new(k, v));
        }
    }

    // 2. Split `<fields>` from optional `[timestamp]` at first unescaped, unquoted whitespace.
    let rest = rest.trim_start();
    let (fields_str, ts_opt) = split_fields_and_timestamp(rest);
    ensure!(!fields_str.is_empty(), "InfluxDB line missing fields");

    let ts_ms = match ts_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(ts_raw) => {
            let parsed: i64 = ts_raw
                .parse()
                .with_context(|| format!("invalid InfluxDB timestamp {ts_raw:?}"))?;
            precision.to_ms(parsed)
        }
        None => default_ts_ms,
    };

    // 3. Parse comma-separated fields (`k=v`), respecting double-quoted string field values.
    let mut parsed_any_field = false;
    for field_entry in split_fields_entries(fields_str) {
        if field_entry.is_empty() {
            continue;
        }
        let (rk, rv) = split_once_unescaped(field_entry, '=')
            .with_context(|| format!("invalid InfluxDB field {field_entry:?}"))?;
        let field_name = unescape_influx(rk);
        ensure!(!field_name.is_empty(), "empty InfluxDB field key");
        parsed_any_field = true;

        let Some(value) = parse_influx_field_value(rv)? else {
            // Quoted string field -> skip cleanly without failing numeric fields on same line.
            continue;
        };

        ensure!(
            batch.samples.len() < MAX_PUSH_SAMPLES,
            "InfluxDB batch exceeds maximum {MAX_PUSH_SAMPLES} samples"
        );
        let mut labels = Vec::with_capacity(base_labels.len() + 1);
        labels.push(Label::new(
            "__name__",
            format!("{measurement}_{field_name}"),
        ));
        labels.extend(base_labels.iter().cloned());
        normalize_labels(&mut labels);

        batch.samples.push(SeriesSample {
            labels,
            value,
            ts_ms,
            start_ts_ms: 0,
        });
    }

    ensure!(parsed_any_field, "InfluxDB line had no fields");
    Ok(())
}

fn parse_influx_field_value(raw: &str) -> Result<Option<f64>> {
    let s = raw.trim();
    ensure!(!s.is_empty(), "empty InfluxDB field value");
    if s.starts_with('"') {
        ensure!(
            s.len() >= 2 && s.ends_with('"'),
            "unterminated InfluxDB string field"
        );
        return Ok(None);
    }
    if let Some(int_str) = s.strip_suffix('i') {
        let v: i64 = int_str
            .parse()
            .with_context(|| format!("invalid InfluxDB integer field {s:?}"))?;
        return Ok(Some(v as f64));
    }
    if let Some(uint_str) = s.strip_suffix('u') {
        let v: u64 = uint_str
            .parse()
            .with_context(|| format!("invalid InfluxDB unsigned field {s:?}"))?;
        return Ok(Some(v as f64));
    }
    match s {
        "t" | "T" | "true" | "TRUE" | "True" => return Ok(Some(1.0)),
        "f" | "F" | "false" | "FALSE" | "False" => return Ok(Some(0.0)),
        _ => {}
    }
    let v: f64 = s
        .parse()
        .with_context(|| format!("invalid InfluxDB float field {s:?}"))?;
    Ok(Some(v))
}

fn split_unescaped_ws(s: &str) -> Option<(&str, &str)> {
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == ' ' || ch == '\t' {
            return Some((&s[..idx], &s[idx + 1..]));
        }
    }
    None
}

fn split_fields_and_timestamp(s: &str) -> (&str, Option<&str>) {
    let mut escaped = false;
    let mut in_quotes = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if !in_quotes && (ch == ' ' || ch == '\t') {
            return (&s[..idx], Some(&s[idx + 1..]));
        }
    }
    (s, None)
}

fn split_fields_entries(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut escaped = false;
    let mut in_quotes = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if !in_quotes && ch == ',' {
            out.push(&s[start..idx]);
            start = idx + 1;
        }
    }
    out.push(&s[start..]);
    out
}

fn split_unescaped(s: &str, delim: char) -> impl Iterator<Item = &str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == delim {
            parts.push(&s[start..idx]);
            start = idx + ch.len_utf8();
        }
    }
    parts.push(&s[start..]);
    parts.into_iter()
}

fn split_once_unescaped(s: &str, delim: char) -> Option<(&str, &str)> {
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == delim {
            return Some((&s[..idx], &s[idx + ch.len_utf8()..]));
        }
    }
    None
}

fn unescape_influx(s: &str) -> String {
    if !s.contains('\\') {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            } else {
                out.push('\\');
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};

    #[test]
    fn parses_influx_escapes_all_field_types_and_precisions() {
        let lines = r#"
cpu,host=srv\ 1,region=us\,east usage_idle=98.5,cores=8i,procs=12u,healthy=true,note="hello, world" 1700000000000000000
mem,host=srv2 free=512i 1700000001000000000
"#;
        let batch = parse_influx_lines(lines, InfluxPrecision::Ns, 0, &[]).unwrap();
        assert_eq!(batch.samples.len(), 5);

        let idle = batch
            .samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_usage_idle"))
            .unwrap();
        assert_eq!(get_label(&idle.labels, "host"), Some("srv 1"));
        assert_eq!(get_label(&idle.labels, "region"), Some("us,east"));
        assert_eq!(idle.value, 98.5);
        assert_eq!(idle.ts_ms, 1_700_000_000_000);

        let cores = batch
            .samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_cores"))
            .unwrap();
        assert_eq!(cores.value, 8.0);

        let procs = batch
            .samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_procs"))
            .unwrap();
        assert_eq!(procs.value, 12.0);

        let healthy = batch
            .samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_healthy"))
            .unwrap();
        assert_eq!(healthy.value, 1.0);

        // Second precision conversion check
        let b_s = parse_influx_lines("m v=1 1700000000", InfluxPrecision::S, 0, &[]).unwrap();
        assert_eq!(b_s.samples[0].ts_ms, 1_700_000_000_000);
        let b_us =
            parse_influx_lines("m v=1 1700000000000000", InfluxPrecision::Us, 0, &[]).unwrap();
        assert_eq!(b_us.samples[0].ts_ms, 1_700_000_000_000);
    }

    #[test]
    fn fuzz_influx_parser_never_panics() {
        use zm_core::prop::Rng;
        let mut rng = Rng::new(Rng::seed_for("fuzz_influx_lp"));
        let alphabet = b"abc0123456789,= \\\"iuftTF.\n\r#";
        for _ in 0..300 {
            let len = rng.next_usize(160);
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                s.push(alphabet[rng.next_usize(alphabet.len())] as char);
            }
            let _ = parse_influx_lines(&s, InfluxPrecision::Ns, 1000, &[]);
        }
    }
}

//! InfluxDB Line Protocol v1 (`POST /write`) and v2 (`POST /api/v2/write`) push ingestion.
//!
//! Supports `precision=ns|us|u|ms|s`, Influx escaping (`\,`, `\ `, `\=`, `\"`, `\\`),
//! `i` (signed int), `u` (unsigned int), boolean, and float fields mapped to
//! `<measurement>_<field>`, zero-alloc slice iterators, flat SoA batching, and strict DoS bounds.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, PushIngestHandle};
use crate::model::{AgentBatch, FlatBatch, FlatLabel, Label};
use crate::scan::{find4, parse_f64, parse_i64, parse_u64, split_lines, validate_utf8};
use anyhow::{Context, Result, bail, ensure};
use axum::body::Bytes;
use axum::extract::Query;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use smallvec::SmallVec;
use std::borrow::Cow;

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
    let Ok(text) = validate_utf8(&raw) else {
        sink.record_error();
        return (StatusCode::BAD_REQUEST, "InfluxDB body is not valid UTF-8").into_response();
    };

    let mut extra_tags: SmallVec<[Label; 3]> = SmallVec::new();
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

/// Zero-panic, zero-per-sample-allocation parser for InfluxDB Line Protocol payloads
/// writing directly into [`AgentBatch::flat`].
pub fn parse_influx_lines(
    text: &str,
    precision: InfluxPrecision,
    default_ts_ms: i64,
    extra_tags: &[Label],
) -> Result<AgentBatch> {
    let est_samples = (text.len() / 64).clamp(16, MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(
            text.len().min(16 * 1024 * 1024),
            est_samples.saturating_mul(6),
            est_samples,
        ),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };

    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;

    // Intern query-param extra tags ONCE into `batch.flat.bytes`.
    let mut extra_spans: SmallVec<[FlatLabel; 4]> = SmallVec::with_capacity(extra_tags.len());
    for t in extra_tags {
        if !t.name.is_empty() && !t.value.is_empty() && t.name != "__name__" {
            let (no, nl) = batch
                .flat
                .push_bytes(t.name.as_bytes())
                .context("flat batch arena overflow")?;
            let (vo, vl) = batch
                .flat
                .push_bytes(t.value.as_bytes())
                .context("flat batch arena overflow")?;
            extra_spans.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
    }

    let mut base_tags: SmallVec<[FlatLabel; 12]> = SmallVec::new();
    let mut metric_buf = String::with_capacity(64);

    for (line_idx, raw_line) in split_lines(text).enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line).trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        parse_single_influx_line_flat(
            line,
            precision,
            default_ts_ms,
            name_key_span,
            &extra_spans,
            &mut base_tags,
            &mut metric_buf,
            &mut batch.flat,
        )
        .with_context(|| format!("invalid InfluxDB line {}", line_idx + 1))?;
    }

    Ok(batch)
}

#[allow(clippy::too_many_arguments)]
fn parse_single_influx_line_flat(
    line: &str,
    precision: InfluxPrecision,
    default_ts_ms: i64,
    name_key_span: (u32, u32),
    extra_spans: &[FlatLabel],
    base_tags: &mut SmallVec<[FlatLabel; 12]>,
    metric_buf: &mut String,
    flat: &mut FlatBatch,
) -> Result<()> {
    // 1. Split `<measurement>[,tags]` from `<fields> [timestamp]` at first unescaped space/tab.
    let (meas_and_tags, rest) = split_unescaped_ws(line)
        .context("InfluxDB line missing whitespace separating tags and fields")?;
    ensure!(!meas_and_tags.is_empty(), "empty InfluxDB measurement");

    let mut tag_parts = SplitUnescaped::new(meas_and_tags, b',');
    let raw_meas = tag_parts.next().context("missing measurement")?;
    let measurement = unescape_influx_cow(raw_meas);
    ensure!(!measurement.is_empty(), "empty InfluxDB measurement");

    // Copy tag bytes into `flat.bytes` ONCE for this line; every field reuses the exact spans!
    base_tags.clear();
    base_tags.extend_from_slice(extra_spans);
    for pair in tag_parts {
        if pair.is_empty() {
            continue;
        }
        let (rk, rv) = split_once_unescaped(pair, b'=')
            .with_context(|| format!("invalid InfluxDB tag {pair:?}"))?;
        let k = unescape_influx_cow(rk);
        let v = unescape_influx_cow(rv);
        if !k.is_empty() && !v.is_empty() && k.as_ref() != "__name__" {
            let (no, nl) = flat
                .push_bytes(k.as_bytes())
                .context("flat batch arena overflow")?;
            let (vo, vl) = flat
                .push_bytes(v.as_bytes())
                .context("flat batch arena overflow")?;
            base_tags.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
    }

    // 2. Split `<fields>` from optional `[timestamp]` at first unescaped, unquoted whitespace.
    let rest = rest.trim_start();
    let (fields_str, ts_opt) = split_fields_and_timestamp(rest);
    ensure!(!fields_str.is_empty(), "InfluxDB line missing fields");

    let ts_ms = match ts_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(ts_raw) => {
            let parsed: i64 = parse_i64(ts_raw)
                .with_context(|| format!("invalid InfluxDB timestamp {ts_raw:?}"))?;
            precision.to_ms(parsed)
        }
        None => default_ts_ms,
    };

    // 3. Parse comma-separated fields using zero-alloc slice iterator `SplitFieldsEntries`.
    let mut parsed_any_field = false;
    for field_entry in SplitFieldsEntries::new(fields_str) {
        if field_entry.is_empty() {
            continue;
        }
        let (rk, rv) = split_once_unescaped(field_entry, b'=')
            .with_context(|| format!("invalid InfluxDB field {field_entry:?}"))?;
        let field_name = unescape_influx_cow(rk);
        ensure!(!field_name.is_empty(), "empty InfluxDB field key");
        parsed_any_field = true;

        let Some(value) = parse_influx_field_value(rv)? else {
            continue;
        };

        ensure!(
            flat.len() < MAX_PUSH_SAMPLES,
            "InfluxDB batch exceeds maximum {MAX_PUSH_SAMPLES} samples"
        );

        metric_buf.clear();
        metric_buf.push_str(&measurement);
        metric_buf.push('_');
        metric_buf.push_str(&field_name);
        let (mvo, mvl) = flat
            .push_bytes(metric_buf.as_bytes())
            .context("flat batch arena overflow")?;

        let label_start = flat.labels.len();
        flat.labels.reserve(base_tags.len() + 1);
        flat.labels.push(FlatLabel {
            name_off: name_key_span.0,
            name_len: name_key_span.1,
            val_off: mvo,
            val_len: mvl,
        });
        flat.labels.extend_from_slice(base_tags);
        flat.finish_sample(label_start, value, ts_ms, 0);
    }

    ensure!(parsed_any_field, "InfluxDB line had no fields");
    Ok(())
}

#[inline]
fn parse_influx_field_value(raw: &str) -> Result<Option<f64>> {
    let s = raw.trim();
    ensure!(!s.is_empty(), "empty InfluxDB field value");
    let bytes = s.as_bytes();
    if bytes[0] == b'"' {
        ensure!(
            bytes.len() >= 2 && bytes[bytes.len() - 1] == b'"',
            "unterminated InfluxDB string field"
        );
        return Ok(None);
    }
    if let Some(int_str) = s.strip_suffix('i') {
        let v: i64 =
            parse_i64(int_str).with_context(|| format!("invalid InfluxDB integer field {s:?}"))?;
        return Ok(Some(v as f64));
    }
    if let Some(uint_str) = s.strip_suffix('u') {
        let v: u64 = parse_u64(uint_str)
            .with_context(|| format!("invalid InfluxDB unsigned field {s:?}"))?;
        return Ok(Some(v as f64));
    }
    match s {
        "t" | "T" | "true" | "TRUE" | "True" => return Ok(Some(1.0)),
        "f" | "F" | "false" | "FALSE" | "False" => return Ok(Some(0.0)),
        _ => {}
    }
    let v: f64 = parse_f64(s).with_context(|| format!("invalid InfluxDB float field {s:?}"))?;
    Ok(Some(v))
}

/// Index of the first byte equal to `a` or `b` that is not escaped by a preceding `\`
/// (a backslash always consumes the following byte), scanning with [`find4`].
#[inline]
fn find_unescaped(bytes: &[u8], a: u8, b: u8) -> Option<usize> {
    let mut i = 0usize;
    while i < bytes.len() {
        let k = i + find4(&bytes[i..], b'\\', a, b, a);
        match bytes.get(k) {
            None => return None,
            Some(b'\\') => i = k + 2,
            Some(_) => return Some(k),
        }
    }
    None
}

/// Like [`find_unescaped`], but `a`/`b` inside (unescaped) double-quoted spans are ignored.
#[inline]
fn find_unquoted(bytes: &[u8], a: u8, b: u8) -> Option<usize> {
    let mut i = 0usize;
    let mut in_quotes = false;
    while i < bytes.len() {
        let rest = &bytes[i..];
        let k = i + if in_quotes {
            find4(rest, b'\\', b'"', b'"', b'"')
        } else {
            find4(rest, b'\\', b'"', a, b)
        };
        match bytes.get(k) {
            None => return None,
            Some(b'\\') => i = k + 2,
            Some(b'"') => {
                in_quotes = !in_quotes;
                i = k + 1;
            }
            Some(_) => return Some(k),
        }
    }
    None
}

#[inline]
fn split_unescaped_ws(s: &str) -> Option<(&str, &str)> {
    // Split points are ASCII delimiters, hence always char boundaries.
    find_unescaped(s.as_bytes(), b' ', b'\t').map(|i| (&s[..i], &s[i + 1..]))
}

#[inline]
fn split_fields_and_timestamp(s: &str) -> (&str, Option<&str>) {
    match find_unquoted(s.as_bytes(), b' ', b'\t') {
        Some(i) => (&s[..i], Some(&s[i + 1..])),
        None => (s, None),
    }
}

/// Zero-allocation iterator over unescaped ASCII-delimited segments.
struct SplitUnescaped<'a> {
    rest: Option<&'a str>,
    delim: u8,
}

impl<'a> SplitUnescaped<'a> {
    #[inline]
    fn new(s: &'a str, delim: u8) -> Self {
        Self {
            rest: Some(s),
            delim,
        }
    }
}

impl<'a> Iterator for SplitUnescaped<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let s = self.rest?;
        match find_unescaped(s.as_bytes(), self.delim, self.delim) {
            Some(i) => {
                self.rest = Some(&s[i + 1..]);
                Some(&s[..i])
            }
            None => {
                self.rest = None;
                Some(s)
            }
        }
    }
}

/// Zero-allocation iterator over comma-separated InfluxDB fields respecting quoted strings.
struct SplitFieldsEntries<'a> {
    rest: Option<&'a str>,
}

impl<'a> SplitFieldsEntries<'a> {
    #[inline]
    fn new(s: &'a str) -> Self {
        Self { rest: Some(s) }
    }
}

impl<'a> Iterator for SplitFieldsEntries<'a> {
    type Item = &'a str;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let s = self.rest?;
        match find_unquoted(s.as_bytes(), b',', b',') {
            Some(i) => {
                self.rest = Some(&s[i + 1..]);
                Some(&s[..i])
            }
            None => {
                self.rest = None;
                Some(s)
            }
        }
    }
}

#[inline]
fn split_once_unescaped(s: &str, delim: u8) -> Option<(&str, &str)> {
    find_unescaped(s.as_bytes(), delim, delim).map(|i| (&s[..i], &s[i + 1..]))
}

#[inline]
fn unescape_influx_cow(s: &str) -> Cow<'_, str> {
    if !s.as_bytes().contains(&b'\\') {
        return Cow::Borrowed(s);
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
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};

    /// Pre-SIMD scalar reference: first unescaped (and optionally unquoted) byte in `set`.
    fn ref_find(s: &str, set: &[u8], quote_aware: bool) -> Option<usize> {
        let bytes = s.as_bytes();
        let (mut i, mut escaped, mut in_quotes) = (0usize, false, false);
        while i < bytes.len() {
            let b = bytes[i];
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if quote_aware && b == b'"' {
                in_quotes = !in_quotes;
            } else if !in_quotes && set.contains(&b) {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    #[test]
    fn simd_influx_scanners_match_scalar_reference() {
        let pieces = [
            "a",
            "bc",
            " ",
            "\t",
            ",",
            "=",
            "\\",
            "\"",
            "é",
            "中",
            "😀",
            "\\ ",
            "\\,",
            "\\\"",
            "longmeasurementname",
            "tag_key_long_enough",
        ];
        let mut rng = zm_core::prop::Rng::new(zm_core::prop::Rng::seed_for("zm-agent-influx"));
        for _ in 0..20_000 {
            let n = rng.next_usize(48);
            let s: String = (0..n).map(|_| *rng.choose(&pieces)).collect();
            let b = s.as_bytes();
            assert_eq!(find_unescaped(b, b' ', b'\t'), ref_find(&s, b" \t", false));
            assert_eq!(find_unescaped(b, b',', b','), ref_find(&s, b",", false));
            assert_eq!(find_unescaped(b, b'=', b'='), ref_find(&s, b"=", false));
            assert_eq!(find_unquoted(b, b' ', b'\t'), ref_find(&s, b" \t", true));
            assert_eq!(find_unquoted(b, b',', b','), ref_find(&s, b",", true));
            let parts: Vec<&str> = SplitUnescaped::new(&s, b',').collect();
            assert_eq!(parts.concat().len() + parts.len() - 1, s.len(), "{s:?}");
            let fields: Vec<&str> = SplitFieldsEntries::new(&s).collect();
            assert_eq!(fields.join(","), s, "{s:?}");
            // Never panics on any split point (all are ASCII char boundaries).
            let _ = split_unescaped_ws(&s);
            let _ = split_fields_and_timestamp(&s);
            let _ = split_once_unescaped(&s, b'=');
        }
    }

    #[test]
    fn influx_numeric_fields_and_timestamps_are_bit_exact() {
        let line = "m,host=h\\ 1 a=-0.0,b=-0,c=9007199254740993,d=9007199254740993i,\
                    e=-9223372036854775808i,f=18446744073709551615u,g=NaN,h=-inf,\
                    i=123456789012345,j=-42i,k=007 1700000000123456789";
        let batch = parse_influx_lines(line, InfluxPrecision::Ns, 0, &[]).unwrap();
        let samples = batch.all_samples_cloned();
        let get = |f: &str| {
            samples
                .iter()
                .find(|s| metric_name(&s.labels) == Some(&format!("m_{f}")))
                .unwrap()
        };
        let bits = |f: &str| get(f).value.to_bits();
        assert_eq!(bits("a"), (-0.0f64).to_bits());
        assert_eq!(bits("b"), (-0.0f64).to_bits());
        assert_eq!(
            bits("c"),
            "9007199254740993".parse::<f64>().unwrap().to_bits()
        );
        assert_eq!(bits("d"), (9_007_199_254_740_993i64 as f64).to_bits());
        assert_eq!(bits("e"), (i64::MIN as f64).to_bits());
        assert_eq!(bits("f"), (u64::MAX as f64).to_bits());
        assert!(get("g").value.is_nan());
        assert_eq!(bits("h"), f64::NEG_INFINITY.to_bits());
        assert_eq!(bits("i"), 123_456_789_012_345f64.to_bits());
        assert_eq!(bits("j"), (-42.0f64).to_bits());
        assert_eq!(bits("k"), 7.0f64.to_bits());
        assert_eq!(get_label(&get("a").labels, "host"), Some("h 1"));
        assert_eq!(get("a").ts_ms, 1_700_000_000_123);

        let ms = parse_influx_lines("m v=1 -1700000000123", InfluxPrecision::Ms, 0, &[]).unwrap();
        assert_eq!(ms.flat.samples[0].ts_ms, -1_700_000_000_123);
        for bad in [
            "m v=1 9223372036854775808",
            "m v=1 17e8",
            "m v=18446744073709551616u",
            "m v=-1u",
            "m v=9223372036854775808i",
            "m v=1.5i",
        ] {
            assert!(
                parse_influx_lines(bad, InfluxPrecision::Ns, 0, &[]).is_err(),
                "{bad:?}"
            );
        }
        // Escaped quotes/backslashes inside string fields and UTF-8 tags survive SIMD splits.
        let utf =
            "温度,城市=北京\\,东城,emoji=😀 s=\"a \\\"quoted\\\", str\",v=1.25 1700000000000000000";
        let b = parse_influx_lines(utf, InfluxPrecision::Ns, 0, &[]).unwrap();
        let s = b.all_samples_cloned();
        assert_eq!(s.len(), 1);
        assert_eq!(metric_name(&s[0].labels), Some("温度_v"));
        assert_eq!(get_label(&s[0].labels, "城市"), Some("北京,东城"));
        assert_eq!(get_label(&s[0].labels, "emoji"), Some("😀"));
        assert_eq!(s[0].value, 1.25);
    }

    #[test]
    fn parses_influx_escapes_all_field_types_and_precisions() {
        let lines = r#"
cpu,host=srv\ 1,region=us\,east usage_idle=98.5,cores=8i,procs=12u,healthy=true,note="hello, world" 1700000000000000000
mem,host=srv2 free=512i 1700000001000000000
"#;
        let batch = parse_influx_lines(lines, InfluxPrecision::Ns, 0, &[]).unwrap();
        let samples = batch.all_samples_cloned();
        assert_eq!(samples.len(), 5);

        let idle = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_usage_idle"))
            .unwrap();
        assert_eq!(get_label(&idle.labels, "host"), Some("srv 1"));
        assert_eq!(get_label(&idle.labels, "region"), Some("us,east"));
        assert_eq!(idle.value, 98.5);
        assert_eq!(idle.ts_ms, 1_700_000_000_000);

        let cores = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_cores"))
            .unwrap();
        assert_eq!(cores.value, 8.0);

        let procs = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_procs"))
            .unwrap();
        assert_eq!(procs.value, 12.0);

        let healthy = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_healthy"))
            .unwrap();
        assert_eq!(healthy.value, 1.0);

        let b_s = parse_influx_lines("m v=1 1700000000", InfluxPrecision::S, 0, &[]).unwrap();
        assert_eq!(b_s.flat.samples[0].ts_ms, 1_700_000_000_000);
        let b_us =
            parse_influx_lines("m v=1 1700000000000000", InfluxPrecision::Us, 0, &[]).unwrap();
        assert_eq!(b_us.flat.samples[0].ts_ms, 1_700_000_000_000);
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

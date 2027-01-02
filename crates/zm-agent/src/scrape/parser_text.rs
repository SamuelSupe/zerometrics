//! High-speed, zero-panic Prometheus Text `0.0.4`, OpenMetrics `1.0`, and Prometheus `3.x`
//! UTF-8 quoted exposition parser with `# TYPE`/`# HELP`/`# UNIT`, `_created` timestamps,
//! `# {trace_id="..."}` Exemplars, scrape limits, reusable inflate scratch, and flat SoA output.

use crate::http_util::decompress_bounded_into;
use crate::model::{
    AgentBatch, FlatBatch, FlatLabel, Label, SeriesExemplar, SeriesMetadata,
    canonicalize_flat_slice, normalize_labels, slice_in,
};
use crate::scan::{parse_f64, parse_i64_fast, split_lines, validate_utf8};
use anyhow::{Context, Result, bail, ensure};
use hashbrown::HashMap;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeMap;
use xxhash_rust::xxh3::xxh3_64;

/// Default maximum decompressed exposition body (32 MiB) when `body_size_limit == 0`.
pub const DEFAULT_MAX_SCRAPE_BYTES: usize = 32 * 1024 * 1024;
/// Default maximum exemplars retained per single scrape to bound memory.
pub const DEFAULT_MAX_EXEMPLARS_PER_SCRAPE: usize = 10_000;
/// Maximum number of exemplar labels per single exemplar.
const MAX_EXEMPLAR_LABELS: usize = 32;
/// Maximum retained thread-local inflate scratch buffer capacity (4 MiB).
const MAX_RETAINED_INFLATE_BUF: usize = 4 * 1024 * 1024;

thread_local! {
    static SCRAPE_INFLATE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static ESCAPE_SCRATCH: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Per-scrape parsing guardrails mirrored from [`crate::config::ScrapeConfig`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ScrapeParseLimits {
    pub sample_limit: usize,
    pub label_limit: usize,
    pub label_name_length_limit: usize,
    pub label_value_length_limit: usize,
    pub max_exemplars: usize,
}

impl ScrapeParseLimits {
    #[inline]
    pub fn effective_max_exemplars(&self) -> usize {
        if self.max_exemplars == 0 {
            DEFAULT_MAX_EXEMPLARS_PER_SCRAPE
        } else {
            self.max_exemplars
        }
    }

    #[inline]
    fn has_label_limits(&self) -> bool {
        self.label_limit > 0
            || self.label_name_length_limit > 0
            || self.label_value_length_limit > 0
    }

    pub fn validate_labels(&self, labels: &[Label]) -> Result<()> {
        if self.label_limit > 0 && labels.len() > self.label_limit {
            bail!(
                "series label count {} exceeds label_limit {}",
                labels.len(),
                self.label_limit
            );
        }
        for l in labels {
            if self.label_name_length_limit > 0 && l.name.len() > self.label_name_length_limit {
                bail!(
                    "label name length {} exceeds label_name_length_limit {}",
                    l.name.len(),
                    self.label_name_length_limit
                );
            }
            if self.label_value_length_limit > 0 && l.value.len() > self.label_value_length_limit {
                bail!(
                    "label value length {} exceeds label_value_length_limit {}",
                    l.value.len(),
                    self.label_value_length_limit
                );
            }
        }
        Ok(())
    }

    #[inline]
    fn validate_flat_labels(&self, labels: &[FlatLabel]) -> Result<()> {
        if self.label_limit > 0 && labels.len() > self.label_limit {
            bail!(
                "series label count {} exceeds label_limit {}",
                labels.len(),
                self.label_limit
            );
        }
        for l in labels {
            if self.label_name_length_limit > 0
                && (l.name_len as usize) > self.label_name_length_limit
            {
                bail!(
                    "label name length {} exceeds label_name_length_limit {}",
                    l.name_len,
                    self.label_name_length_limit
                );
            }
            if self.label_value_length_limit > 0
                && (l.val_len as usize) > self.label_value_length_limit
            {
                bail!(
                    "label value length {} exceeds label_value_length_limit {}",
                    l.val_len,
                    self.label_value_length_limit
                );
            }
        }
        Ok(())
    }
}

/// Parse a (possibly gzip/zstd compressed) Prometheus Text 0.0.4 or OpenMetrics 1.0 payload
/// directly into an [`AgentBatch`] using [`FlatBatch`] storage and a reusable inflate buffer.
pub fn parse_text_exposition(
    body: &[u8],
    content_encoding: Option<&str>,
    is_openmetrics: bool,
    default_ts_ms: i64,
    honor_timestamps: bool,
    limits: &ScrapeParseLimits,
    max_decompressed_bytes: usize,
) -> Result<AgentBatch> {
    let cap = if max_decompressed_bytes == 0 {
        DEFAULT_MAX_SCRAPE_BYTES
    } else {
        max_decompressed_bytes
    };
    let enc = content_encoding
        .map(|s| s.split(',').next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty());
    match enc {
        None => {
            ensure!(
                body.len() <= cap,
                "payload size {} exceeds limit {cap}",
                body.len()
            );
            let text = validate_utf8(body).context("scrape payload is not valid UTF-8")?;
            parse_text_str(
                text,
                is_openmetrics,
                default_ts_ms,
                honor_timestamps,
                limits,
            )
        }
        Some(e) if e.eq_ignore_ascii_case("identity") || e.eq_ignore_ascii_case("none") => {
            ensure!(
                body.len() <= cap,
                "payload size {} exceeds limit {cap}",
                body.len()
            );
            let text = validate_utf8(body).context("scrape payload is not valid UTF-8")?;
            parse_text_str(
                text,
                is_openmetrics,
                default_ts_ms,
                honor_timestamps,
                limits,
            )
        }
        Some(_) => SCRAPE_INFLATE_SCRATCH.with(|cell| {
            let mut raw = cell.borrow_mut();
            decompress_bounded_into(body, content_encoding, cap, &mut raw)?;
            let res = match validate_utf8(&raw) {
                Ok(text) => parse_text_str(
                    text,
                    is_openmetrics,
                    default_ts_ms,
                    honor_timestamps,
                    limits,
                ),
                Err(e) => Err(e).context("scrape payload is not valid UTF-8"),
            };
            if raw.capacity() > MAX_RETAINED_INFLATE_BUF {
                raw.clear();
                raw.shrink_to(MAX_RETAINED_INFLATE_BUF);
            }
            res
        }),
    }
}

/// Parse an already-decompressed UTF-8 Prometheus Text / OpenMetrics exposition string
/// directly into [`AgentBatch::flat`] with ~0 per-sample heap allocations.
pub fn parse_text_str(
    text: &str,
    is_openmetrics: bool,
    default_ts_ms: i64,
    honor_timestamps: bool,
    limits: &ScrapeParseLimits,
) -> Result<AgentBatch> {
    let est_samples = (text.len() / 72).clamp(16, 131_072);
    let est_samples = if limits.sample_limit > 0 {
        est_samples.min(limits.sample_limit)
    } else {
        est_samples
    };
    let est_bytes = text.len().min(16 * 1024 * 1024);
    let est_labels = est_samples.saturating_mul(6);

    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(est_bytes, est_labels, est_samples),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };

    // Intern `"__name__"` ONCE at offset 0 of `batch.flat.bytes` so every sample shares it.
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;

    let mut meta_map: BTreeMap<String, SeriesMetadata> = BTreeMap::new();
    // 128-bit collision-free key `(xxh3_64(base_metric_name), non_name_fp)` -> zero String allocs!
    let mut created_map: HashMap<(u64, u64), i64> = HashMap::new();
    let max_exemplars = limits.effective_max_exemplars();
    let mut saw_eof = false;

    for (line_idx, raw_line) in split_lines(text).enumerate() {
        let line = trim_ascii_whitespace(raw_line.strip_suffix('\r').unwrap_or(raw_line));
        if line.is_empty() {
            continue;
        }
        let first_byte = line.as_bytes()[0];
        if saw_eof && first_byte == b'#' {
            continue;
        }
        if first_byte == b'#' {
            let rest = trim_ascii_start(&line[1..]);
            if rest == "EOF" {
                saw_eof = true;
                continue;
            }
            parse_metadata_comment(rest, &mut meta_map);
            continue;
        }

        if limits.sample_limit > 0 && batch.flat.len() >= limits.sample_limit {
            bail!(
                "scrape sample count exceeds sample_limit {}",
                limits.sample_limit
            );
        }

        let sample_idx = parse_sample_line_flat(
            line,
            name_key_span,
            is_openmetrics,
            default_ts_ms,
            honor_timestamps,
            limits,
            max_exemplars,
            &mut batch,
        )
        .with_context(|| format!("invalid metric line {}", line_idx + 1))?;

        // Track OpenMetrics `_created` timestamps via zero-alloc streaming `non_name_fingerprint`.
        if let Some(mn) = batch.flat.metric_name(sample_idx)
            && mn.len() > 8
            && let Some(base) = mn.strip_suffix("_created")
            && !base.is_empty()
        {
            let val = batch.flat.samples[sample_idx].value;
            if val.is_finite() && val > 0.0 {
                let created_ms = (val * 1000.0).round() as i64;
                let base_hash = xxh3_64(base.as_bytes());
                let non_name_fp = batch.flat.non_name_fingerprint(sample_idx);
                created_map.insert((base_hash, non_name_fp), created_ms);
            }
        }
    }

    // Attach OpenMetrics `_created` start timestamps onto matching samples in this scrape.
    if !created_map.is_empty() {
        for idx in 0..batch.flat.len() {
            let created_opt = if let Some(mn) = batch.flat.metric_name(idx) {
                if mn.ends_with("_created") {
                    None
                } else {
                    let base = strip_openmetrics_suffix(mn);
                    let fp = batch.flat.non_name_fingerprint(idx);
                    created_map
                        .get(&(xxh3_64(base.as_bytes()), fp))
                        .copied()
                        .or_else(|| {
                            (base != mn)
                                .then(|| created_map.get(&(xxh3_64(mn.as_bytes()), fp)).copied())
                                .flatten()
                        })
                }
            } else {
                None
            };
            if let Some(created_ms) = created_opt {
                batch.flat.samples[idx].start_ts_ms = created_ms;
            }
        }
    }

    batch.metadata.extend(meta_map.into_values());
    Ok(batch)
}

#[inline]
fn trim_ascii_start(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    &s[i..]
}

#[inline]
fn trim_ascii_whitespace(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut end = bytes.len();
    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    &s[start..end]
}

#[inline]
fn strip_openmetrics_suffix(name: &str) -> &str {
    for suffix in ["_total", "_bucket", "_count", "_sum"] {
        if let Some(base) = name.strip_suffix(suffix)
            && !base.is_empty()
        {
            return base;
        }
    }
    name
}

fn parse_metadata_comment(rest: &str, meta_map: &mut BTreeMap<String, SeriesMetadata>) {
    let (keyword, after_kw) = match split_first_token(rest) {
        Some(pair) => pair,
        None => return,
    };
    let after_kw = after_kw.trim_start();
    match keyword {
        "HELP" => {
            if let Ok((name, rem)) = parse_metric_name_token(after_kw) {
                let help = unescape_help(rem.trim_start());
                let entry = meta_map
                    .entry(name.clone())
                    .or_insert_with(|| SeriesMetadata {
                        metric_family: name,
                        kind: 0,
                        help: String::new(),
                        unit: String::new(),
                    });
                entry.help = help;
            }
        }
        "TYPE" => {
            if let Ok((name, rem)) = parse_metric_name_token(after_kw) {
                let type_tok = rem.split_whitespace().next().unwrap_or("");
                let kind = parse_metric_type_str(type_tok);
                let entry = meta_map
                    .entry(name.clone())
                    .or_insert_with(|| SeriesMetadata {
                        metric_family: name,
                        kind,
                        help: String::new(),
                        unit: String::new(),
                    });
                entry.kind = kind;
            }
        }
        "UNIT" => {
            if let Ok((name, rem)) = parse_metric_name_token(after_kw) {
                let unit = rem.trim().to_owned();
                let entry = meta_map
                    .entry(name.clone())
                    .or_insert_with(|| SeriesMetadata {
                        metric_family: name,
                        kind: 0,
                        help: String::new(),
                        unit: String::new(),
                    });
                entry.unit = unit;
            }
        }
        _ => {}
    }
}

/// Map Prometheus/OpenMetrics `# TYPE` string to `prompb::MetricMetadata::MetricType` integer.
pub fn parse_metric_type_str(raw: &str) -> i32 {
    match raw.to_ascii_lowercase().as_str() {
        "counter" => 1,
        "gauge" => 2,
        "histogram" => 3,
        "gaugehistogram" => 4,
        "summary" => 5,
        "info" => 6,
        "stateset" => 7,
        _ => 0,
    }
}

fn split_first_token(s: &str) -> Option<(&str, &str)> {
    let s = s.trim_start();
    if s.is_empty() {
        return None;
    }
    let idx = s.find(|c: char| c.is_ascii_whitespace()).unwrap_or(s.len());
    Some((&s[..idx], &s[idx..]))
}

fn parse_metric_name_token(s: &str) -> Result<(String, &str)> {
    let s = s.trim_start();
    ensure!(!s.is_empty(), "empty metric name");
    if s.starts_with('"') {
        let (cow, rem) = parse_quoted_str_cow(s)?;
        Ok((cow.into_owned(), rem))
    } else {
        let end = s
            .find(|c: char| c.is_ascii_whitespace() || c == '{')
            .unwrap_or(s.len());
        ensure!(end > 0, "empty metric name");
        Ok((s[..end].to_owned(), &s[end..]))
    }
}

fn unescape_help(s: &str) -> String {
    if !s.contains('\\') {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[inline]
fn next_ascii_token(s: &str) -> Option<(&str, &str)> {
    let s = trim_ascii_start(s);
    if s.is_empty() {
        return None;
    }
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    Some((&s[..i], &s[i..]))
}

/// End of an unquoted metric name: first `{` or [`u8::is_ascii_whitespace`] byte.
#[inline]
fn metric_name_end(bytes: &[u8]) -> usize {
    let mut end = 0;
    while end < bytes.len() && bytes[end] != b'{' && !bytes[end].is_ascii_whitespace() {
        end += 1;
    }
    end
}

/// End of an unquoted label name: first `=`, `,`, `}` or [`u8::is_ascii_whitespace`] byte.
#[inline]
fn label_name_end(bytes: &[u8]) -> usize {
    let mut end = 0;
    while end < bytes.len()
        && bytes[end] != b'='
        && bytes[end] != b','
        && bytes[end] != b'}'
        && !bytes[end].is_ascii_whitespace()
    {
        end += 1;
    }
    end
}

/// First `"`, `\\`, or `\n` inside a quoted string body (or `bytes.len()`).
#[inline]
fn quoted_stop(bytes: &[u8]) -> usize {
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' | b'\\' | b'\n' => break,
            _ => i += 1,
        }
    }
    i
}

#[allow(clippy::too_many_arguments)]
fn parse_sample_line_flat(
    line: &str,
    name_key_span: (u32, u32),
    is_openmetrics: bool,
    default_ts_ms: i64,
    honor_timestamps: bool,
    limits: &ScrapeParseLimits,
    max_exemplars: usize,
    batch: &mut AgentBatch,
) -> Result<usize> {
    let label_start = batch.flat.labels.len();
    let mut rest = trim_ascii_start(line);

    if rest.as_bytes().first() == Some(&b'{') {
        // Prometheus 3.x UTF-8 quoted metric syntax: `{"my.metric", "my.label"="v"} 1.0`
        rest = parse_label_block_flat(rest, true, name_key_span, &mut batch.flat)?;
    } else {
        let bytes = rest.as_bytes();
        let end = metric_name_end(bytes);
        ensure!(end > 0, "missing metric name");
        let name = &rest[..end];
        let (vo, vl) = batch
            .flat
            .push_bytes(name.as_bytes())
            .context("flat batch arena overflow")?;
        batch.flat.labels.push(FlatLabel {
            name_off: name_key_span.0,
            name_len: name_key_span.1,
            val_off: vo,
            val_len: vl,
        });
        rest = &rest[end..];
        let trimmed = trim_ascii_start(rest);
        if trimmed.as_bytes().first() == Some(&b'{') {
            rest = parse_label_block_flat(trimmed, false, name_key_span, &mut batch.flat)?;
        }
    }

    let kept = canonicalize_flat_slice(&batch.flat.bytes, &mut batch.flat.labels[label_start..]);
    batch.flat.labels.truncate(label_start + kept);
    let label_slice = &batch.flat.labels[label_start..label_start + kept];

    let has_name = label_slice
        .first()
        .is_some_and(|l| slice_in(&batch.flat.bytes, l.name_off, l.name_len) == b"__name__")
        || label_slice
            .binary_search_by(|l| {
                slice_in(&batch.flat.bytes, l.name_off, l.name_len).cmp(b"__name__")
            })
            .is_ok();
    ensure!(has_name, "metric line missing __name__");

    if limits.has_label_limits() {
        limits.validate_flat_labels(label_slice)?;
    }

    // Split optional trailing exemplar (`# {trace_id="..."} val [ts]`).
    let (val_ts_part, exemplar_part) = match rest.as_bytes().iter().position(|&b| b == b'#') {
        Some(hash_idx) => (
            &rest[..hash_idx],
            Some(trim_ascii_whitespace(&rest[hash_idx + 1..])),
        ),
        None => (rest, None),
    };

    let (val_tok, after_val) =
        next_ascii_token(val_ts_part).context("missing metric sample value")?;
    let value = parse_prom_float(val_tok)?;

    let ts_ms = match next_ascii_token(after_val) {
        Some((ts_tok, after_ts)) => {
            ensure!(
                next_ascii_token(after_ts).is_none(),
                "unexpected trailing tokens after sample timestamp"
            );
            let parsed_ts = parse_prom_timestamp(ts_tok, is_openmetrics)?;
            if honor_timestamps {
                parsed_ts
            } else {
                default_ts_ms
            }
        }
        None => default_ts_ms,
    };

    let sample_idx = batch.flat.samples.len();
    let ls_u32 = u32::try_from(label_start).context("flat batch label index overflow")?;
    let ll_u32 = u32::try_from(kept).context("flat batch label count overflow")?;
    batch
        .flat
        .push_canonical_sample(ls_u32, ll_u32, 0, value, ts_ms, 0);

    if let Some(ex_str) = exemplar_part
        && !ex_str.is_empty()
        && batch.exemplars.len() < max_exemplars
        && let Some(ex) =
            parse_exemplar_tail_flat(ex_str, &batch.flat, sample_idx, ts_ms, honor_timestamps)?
    {
        batch.exemplars.push(ex);
    }

    Ok(sample_idx)
}

/// Parse `{...}` label block directly into [`FlatBatch`] with zero `String` allocations on
/// unescaped label names/values (the 99.9% hot path).
fn parse_label_block_flat<'a>(
    input: &'a str,
    allow_quoted_metric_name: bool,
    name_key_span: (u32, u32),
    flat: &mut FlatBatch,
) -> Result<&'a str> {
    let mut s = input
        .strip_prefix('{')
        .context("expected '{' starting label block")?;
    let mut first = true;

    loop {
        s = trim_ascii_start(s);
        let bytes = s.as_bytes();
        let Some(&b0) = bytes.first() else {
            bail!("unterminated label block (missing '}}')");
        };
        if b0 == b'}' {
            return Ok(&s[1..]);
        }

        let (key_span, after_key, was_quoted) = if b0 == b'"' {
            let (span, r) = parse_quoted_into_flat(s, flat)?;
            (span, r, true)
        } else {
            let end = label_name_end(bytes);
            ensure!(end > 0, "empty label name");
            let span = if &s[..end] == "__name__" {
                name_key_span
            } else {
                flat.push_bytes(&s.as_bytes()[..end])
                    .context("flat batch arena overflow")?
            };
            (span, &s[end..], false)
        };

        let after_key = trim_ascii_start(after_key);
        let ak_first = after_key.as_bytes().first().copied();
        if first && allow_quoted_metric_name && was_quoted && ak_first != Some(b'=') {
            flat.labels.push(FlatLabel {
                name_off: name_key_span.0,
                name_len: name_key_span.1,
                val_off: key_span.0,
                val_len: key_span.1,
            });
            first = false;
            if ak_first == Some(b',') {
                s = &after_key[1..];
                continue;
            }
            if ak_first == Some(b'}') {
                return Ok(&after_key[1..]);
            }
            bail!("expected ',' or '}}' after UTF-8 metric name");
        }
        first = false;

        ensure!(ak_first == Some(b'='), "expected '=' after label name");
        ensure!(key_span.1 > 0, "empty label name");
        let after_eq = trim_ascii_start(&after_key[1..]);
        let (val_span, after_val) = parse_quoted_into_flat(after_eq, flat)?;
        flat.labels.push(FlatLabel {
            name_off: key_span.0,
            name_len: key_span.1,
            val_off: val_span.0,
            val_len: val_span.1,
        });

        let after_val = trim_ascii_start(after_val);
        match after_val.as_bytes().first().copied() {
            Some(b',') => {
                s = &after_val[1..];
            }
            Some(b'}') => {
                return Ok(&after_val[1..]);
            }
            _ => bail!("expected ',' or '}}' after label value"),
        }
    }
}

/// Parse a double-quoted string directly into `flat.bytes` with zero heap allocations.
#[inline]
fn parse_quoted_into_flat<'a>(
    input: &'a str,
    flat: &mut FlatBatch,
) -> Result<((u32, u32), &'a str)> {
    let rest = input
        .strip_prefix('"')
        .context("expected opening '\"' for quoted string")?;
    let bytes = rest.as_bytes();
    let i = quoted_stop(bytes);
    match bytes.get(i) {
        Some(b'"') => {
            let span = flat
                .push_bytes(&bytes[..i])
                .context("flat batch arena overflow")?;
            return Ok((span, &rest[i + 1..]));
        }
        Some(b'\n') => bail!("unescaped newline inside quoted string"),
        Some(_) => {}
        None => bail!("unterminated quoted string"),
    }

    ESCAPE_SCRATCH.with(|cell| {
        let mut out = cell.borrow_mut();
        out.clear();
        out.push_str(&rest[..i]);
        let mut iter = rest[i..].char_indices();
        while let Some((idx, ch)) = iter.next() {
            match ch {
                '"' => {
                    let span = flat
                        .push_bytes(out.as_bytes())
                        .context("flat batch arena overflow")?;
                    return Ok((span, &rest[i + idx + 1..]));
                }
                '\\' => match iter.next() {
                    Some((_, 'n')) => out.push('\n'),
                    Some((_, 't')) => out.push('\t'),
                    Some((_, 'r')) => out.push('\r'),
                    Some((_, '"')) => out.push('"'),
                    Some((_, '\\')) => out.push('\\'),
                    Some((_, other)) => {
                        out.push('\\');
                        out.push(other);
                    }
                    None => bail!("unterminated escape sequence in quoted string"),
                },
                '\n' => bail!("unescaped newline inside quoted string"),
                other => out.push(other),
            }
        }
        bail!("unterminated quoted string")
    })
}

/// Parse `{...}` label block into a `Vec<Label>` (used only for rare exemplars).
fn parse_label_block_into<'a>(input: &'a str, labels: &mut Vec<Label>) -> Result<&'a str> {
    let mut s = input
        .strip_prefix('{')
        .context("expected '{' starting label block")?;

    loop {
        s = trim_ascii_start(s);
        let bytes = s.as_bytes();
        let Some(&b0) = bytes.first() else {
            bail!("unterminated label block (missing '}}')");
        };
        if b0 == b'}' {
            return Ok(&s[1..]);
        }

        let (key, after_key) = if b0 == b'"' {
            let (k, r) = parse_quoted_str_cow(s)?;
            (k.into_owned(), r)
        } else {
            let end = label_name_end(bytes);
            ensure!(end > 0, "empty label name");
            (s[..end].to_owned(), &s[end..])
        };

        let after_key = trim_ascii_start(after_key);
        ensure!(
            after_key.as_bytes().first() == Some(&b'='),
            "expected '=' after label name"
        );
        let after_eq = trim_ascii_start(&after_key[1..]);
        let (val, after_val) = parse_quoted_str_cow(after_eq)?;
        ensure!(!key.is_empty(), "empty label name");
        labels.push(Label {
            name: key,
            value: val.into_owned(),
        });

        let after_val = trim_ascii_start(after_val);
        match after_val.as_bytes().first().copied() {
            Some(b',') => {
                s = &after_val[1..];
            }
            Some(b'}') => {
                return Ok(&after_val[1..]);
            }
            _ => bail!("expected ',' or '}}' after label value"),
        }
    }
}

#[inline]
fn parse_quoted_str_cow(input: &str) -> Result<(Cow<'_, str>, &str)> {
    let rest = input
        .strip_prefix('"')
        .context("expected opening '\"' for quoted string")?;
    let bytes = rest.as_bytes();
    let i = quoted_stop(bytes);
    match bytes.get(i) {
        Some(b'"') => return Ok((Cow::Borrowed(&rest[..i]), &rest[i + 1..])),
        Some(b'\n') => bail!("unescaped newline inside quoted string"),
        Some(_) => {}
        None => bail!("unterminated quoted string"),
    }

    let mut out = String::with_capacity(i.saturating_add(16));
    out.push_str(&rest[..i]);
    let mut iter = rest[i..].char_indices();
    while let Some((idx, ch)) = iter.next() {
        match ch {
            '"' => {
                return Ok((Cow::Owned(out), &rest[i + idx + 1..]));
            }
            '\\' => match iter.next() {
                Some((_, 'n')) => out.push('\n'),
                Some((_, 't')) => out.push('\t'),
                Some((_, 'r')) => out.push('\r'),
                Some((_, '"')) => out.push('"'),
                Some((_, '\\')) => out.push('\\'),
                Some((_, other)) => {
                    out.push('\\');
                    out.push(other);
                }
                None => bail!("unterminated escape sequence in quoted string"),
            },
            '\n' => bail!("unescaped newline inside quoted string"),
            other => out.push(other),
        }
    }
    bail!("unterminated quoted string")
}

/// Parse Prometheus/OpenMetrics float (`+Inf`, `-Inf`, `Inf`, `NaN`, `-0.0`, finite numbers).
#[inline]
pub fn parse_prom_float(tok: &str) -> Result<f64> {
    let b = tok.as_bytes();
    if let Some(&first) = b.first()
        && (first.is_ascii_digit() || (first == b'-' && b.get(1).is_some_and(u8::is_ascii_digit)))
    {
        // Exact `<= 15`-digit integers skip the float parser bit-exactly (0 ULP).
        return parse_f64(tok).with_context(|| format!("invalid float value {tok:?}"));
    }
    match tok {
        "+Inf" | "Inf" | "+inf" | "inf" | "+INF" | "INF" => Ok(f64::INFINITY),
        "-Inf" | "-inf" | "-INF" => Ok(f64::NEG_INFINITY),
        "NaN" | "+NaN" | "-NaN" | "nan" | "+nan" | "-nan" | "NAN" => Ok(f64::NAN),
        _ => tok
            .parse::<f64>()
            .with_context(|| format!("invalid float value {tok:?}")),
    }
}

fn parse_prom_timestamp(tok: &str, is_openmetrics: bool) -> Result<i64> {
    // Integer millisecond timestamps (the Prometheus Text norm): SIMD digit parse, exact.
    if !is_openmetrics && let Some(ms) = parse_i64_fast(tok.as_bytes()) {
        return Ok(ms);
    }
    if is_openmetrics || tok.contains('.') || tok.contains('e') || tok.contains('E') {
        let secs: f64 =
            parse_f64(tok).with_context(|| format!("invalid OpenMetrics timestamp {tok:?}"))?;
        ensure!(secs.is_finite(), "non-finite timestamp {tok:?}");
        let ms = secs * 1000.0;
        ensure!(
            ms.is_finite() && ms >= i64::MIN as f64 && ms <= i64::MAX as f64,
            "timestamp out of range {tok:?}"
        );
        Ok(ms.round() as i64)
    } else {
        tok.parse::<i64>()
            .with_context(|| format!("invalid Prometheus integer timestamp {tok:?}"))
    }
}

fn parse_exemplar_tail_flat(
    ex_str: &str,
    flat: &FlatBatch,
    sample_idx: usize,
    fallback_ts_ms: i64,
    honor_timestamps: bool,
) -> Result<Option<SeriesExemplar>> {
    let s = trim_ascii_start(ex_str);
    if !s.starts_with('{') {
        return Ok(None);
    }
    let mut ex_labels = Vec::with_capacity(4);
    let rem = parse_label_block_into(s, &mut ex_labels)?;
    normalize_labels(&mut ex_labels);
    if ex_labels.is_empty() || ex_labels.len() > MAX_EXEMPLAR_LABELS {
        return Ok(None);
    }
    let mut tokens = rem.split_whitespace();
    let val_tok = tokens.next().context("exemplar missing value")?;
    let value = parse_prom_float(val_tok)?;
    let ts_ms = match tokens.next() {
        Some(ts_tok) => {
            let parsed = parse_prom_timestamp(ts_tok, true)?;
            if honor_timestamps {
                parsed
            } else {
                fallback_ts_ms
            }
        }
        None => fallback_ts_ms,
    };
    let sls = flat.sample_labels(sample_idx);
    let mut series_labels = Vec::with_capacity(sls.len());
    for l in sls {
        series_labels.push(Label {
            name: flat.str_at(l.name_off, l.name_len).to_owned(),
            value: flat.str_at(l.val_off, l.val_len).to_owned(),
        });
    }
    Ok(Some(SeriesExemplar {
        series_labels,
        exemplar_labels: ex_labels,
        value,
        ts_ms,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};
    use flate2::{Compression as GzLevel, write::GzEncoder};
    use std::io::Write as _;
    use zm_core::prop::Rng;

    #[test]
    fn parses_openmetrics_metadata_created_exemplars_utf8_and_special_floats() {
        let payload = r#"
# HELP http_requests_total Total HTTP requests\nwith newline
# TYPE http_requests_total counter
# UNIT http_requests_total requests
http_requests_total{method="GET",path="/api"} 42 1700000000.5 # {trace_id="4bf92f3577b34da6a3ce929d0e0e4736",span_id="00f067aa0ba902b7"} 1.25 1700000000.25
http_requests_created{method="GET",path="/api"} 1699999000.0
# TYPE temp_celsius gauge
temp_celsius{loc="a"} -0.0
temp_celsius{loc="b"} +Inf
temp_celsius{loc="c"} -Inf
temp_celsius{loc="d"} NaN
# Prometheus 3.x UTF-8 quoted metric and label names:
{"my.service.latency.seconds", "http.route"="/v1/pay", region="us-east"} 0.042 1700000001.0
{"bare.utf8.metric"} 7
# EOF
"#;
        let batch = parse_text_exposition(
            payload.as_bytes(),
            None,
            true,
            1_700_000_000_000,
            true,
            &ScrapeParseLimits::default(),
            DEFAULT_MAX_SCRAPE_BYTES,
        )
        .unwrap();

        let samples = batch.all_samples_cloned();
        assert_eq!(samples.len(), 8);
        assert_eq!(batch.metadata.len(), 2);
        let http_meta = batch
            .metadata
            .iter()
            .find(|m| m.metric_family == "http_requests_total")
            .unwrap();
        assert_eq!(http_meta.kind, 1);
        assert_eq!(http_meta.unit, "requests");
        assert!(http_meta.help.contains('\n'));

        let req = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("http_requests_total"))
            .unwrap();
        assert_eq!(req.value, 42.0);
        assert_eq!(req.ts_ms, 1_700_000_000_500);
        assert_eq!(req.start_ts_ms, 1_699_999_000_000);

        // Exemplar decoded accurately.
        assert_eq!(batch.exemplars.len(), 1);
        assert_eq!(
            get_label(&batch.exemplars[0].exemplar_labels, "trace_id"),
            Some("4bf92f3577b34da6a3ce929d0e0e4736")
        );
        assert_eq!(batch.exemplars[0].value, 1.25);
        assert_eq!(batch.exemplars[0].ts_ms, 1_700_000_000_250);

        // Special IEEE-754 floats preserved bit-exact.
        let neg_zero = samples
            .iter()
            .find(|s| get_label(&s.labels, "loc") == Some("a"))
            .unwrap();
        assert_eq!(neg_zero.value.to_bits(), (-0.0f64).to_bits());
        let pos_inf = samples
            .iter()
            .find(|s| get_label(&s.labels, "loc") == Some("b"))
            .unwrap();
        assert!(pos_inf.value.is_infinite() && pos_inf.value.is_sign_positive());
        let neg_inf = samples
            .iter()
            .find(|s| get_label(&s.labels, "loc") == Some("c"))
            .unwrap();
        assert!(neg_inf.value.is_infinite() && neg_inf.value.is_sign_negative());
        let nan_s = samples
            .iter()
            .find(|s| get_label(&s.labels, "loc") == Some("d"))
            .unwrap();
        assert!(nan_s.value.is_nan());

        // UTF-8 quoted metric & label names.
        let utf8_s = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("my.service.latency.seconds"))
            .unwrap();
        assert_eq!(get_label(&utf8_s.labels, "http.route"), Some("/v1/pay"));
        assert_eq!(utf8_s.value, 0.042);

        let bare = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("bare.utf8.metric"))
            .unwrap();
        assert_eq!(bare.value, 7.0);
    }

    #[test]
    fn gzip_zstd_decompression_and_scrape_limits_enforced() {
        let raw = b"m1{a=\"1\",b=\"2\"} 10 1700000000123\nm2{a=\"1\"} 20\n";

        // Gzip roundtrip
        let mut gz = GzEncoder::new(Vec::new(), GzLevel::default());
        gz.write_all(raw).unwrap();
        let gz_bytes = gz.finish().unwrap();
        let b_gz = parse_text_exposition(
            &gz_bytes,
            Some("gzip"),
            false,
            5000,
            true,
            &ScrapeParseLimits::default(),
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(b_gz.sample_count(), 2);
        assert_eq!(b_gz.flat.samples[0].ts_ms, 1_700_000_000_123);
        assert_eq!(b_gz.flat.samples[1].ts_ms, 5000);

        // Zstd roundtrip
        let zstd_bytes = zstd::bulk::compress(raw, 3).unwrap();
        let b_zstd = parse_text_exposition(
            &zstd_bytes,
            Some("zstd"),
            false,
            5000,
            false, // honor_timestamps=false forces default_ts_ms
            &ScrapeParseLimits::default(),
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(b_zstd.flat.samples[0].ts_ms, 5000);

        // Enforce sample_limit
        let err = parse_text_str(
            std::str::from_utf8(raw).unwrap(),
            false,
            5000,
            true,
            &ScrapeParseLimits {
                sample_limit: 1,
                ..Default::default()
            },
        );
        assert!(err.is_err());

        // Enforce label_limit
        let err = parse_text_str(
            std::str::from_utf8(raw).unwrap(),
            false,
            5000,
            true,
            &ScrapeParseLimits {
                label_limit: 2,
                ..Default::default()
            },
        );
        assert!(err.is_err());

        // Enforce label_name_length_limit & label_value_length_limit
        assert!(
            parse_text_str(
                "m{longlabel=\"v\"} 1\n",
                false,
                0,
                true,
                &ScrapeParseLimits {
                    label_name_length_limit: 5,
                    ..Default::default()
                },
            )
            .is_err()
        );
        assert!(
            parse_text_str(
                "m{k=\"very_long_value\"} 1\n",
                false,
                0,
                true,
                &ScrapeParseLimits {
                    label_value_length_limit: 4,
                    ..Default::default()
                },
            )
            .is_err()
        );

        // Enforce decompressed body_size_limit bomb guard
        assert!(
            parse_text_exposition(
                &zstd_bytes,
                Some("zstd"),
                false,
                0,
                true,
                &ScrapeParseLimits::default(),
                10,
            )
            .is_err()
        );
    }

    #[test]
    fn fuzz_text_parser_never_panics_on_adversarial_inputs() {
        let mut rng = Rng::new(Rng::seed_for("fuzz_parser_text"));
        let corpus = [
            b"" as &[u8],
            b"{",
            b"{\"",
            b"{\"\\\"",
            br#"m{a="\"}"#,
            b"m{a=\"1\",} 1",
            b"m{a=\"1\"} 1 # {trace_id=\"abc\"}",
            b"m{a=\"1\"} 1 # {bad",
            b"# TYPE ",
            b"# HELP \"unterminated",
            b"{\"a.b\"=1} 2",
            b"\xff\xfe\xfd",
        ];
        for sample in corpus {
            let _ = parse_text_exposition(
                sample,
                None,
                true,
                1000,
                true,
                &ScrapeParseLimits::default(),
                65536,
            );
        }
        let alphabet = b"abc0123456789_{}=\"\\, \t\r\n#.+-eEInfNaN";
        for _ in 0..300 {
            let len = rng.next_usize(180);
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                buf.push(alphabet[rng.next_usize(alphabet.len())]);
            }
            let _ = parse_text_exposition(
                &buf,
                None,
                rng.bool(),
                1000,
                rng.bool(),
                &ScrapeParseLimits::default(),
                65536,
            );
        }
    }

    #[test]
    fn simd_prom_text_utf8_escapes_and_numeric_edge_cases() {
        // Exercises >= 16-byte metric names, label names, quoted label values with escapes and
        // UTF-8 (Chinese + emoji), 13-digit ms integer timestamps, <=15-digit & >15-digit integer
        // values (2^53 + 1 must round via std::parse::<f64>), -0.0, NaN, ±Inf, and exemplars.
        let payload = concat!(
            "very_long_prometheus_metric_name_for_simd_scan{",
            "very_long_label_name_exceeding_sixteen_bytes=\"plain_value_longer_than_sixteen_bytes\",",
            "escaped_label_name=\"prefix_exceeding_sixteen_bytes_with_\\\"quote\\\"_and_\\\\slash\\\\_and_\\nnewline\",",
            "utf8_city=\"北京市东城区_longer_than_16_bytes\",",
            "emoji=\"🚀🎉🔥_metric_label_value\"",
            "} 9007199254740993 1700000000123 # {trace_id=\"0123456789abcdef0123456789abcdef\"} 1.5 1700000000.5\n",
            "exact_15_digit_counter{k=\"v\"} 999999999999999 1700000000456\n",
            "neg_zero_gauge{k=\"v\"} -0.0 -1700000000000\n",
            "neg_zero_int{k=\"v\"} -0 1700000000789\n",
            "nan_gauge{k=\"v\"} NaN\n",
            "pos_inf_gauge{k=\"v\"} +Inf\n",
            "neg_inf_gauge{k=\"v\"} -Inf\n",
            "{\"utf8.metric.名称.😀\",\"utf8.键\"=\"值\\\"quoted\\\"\"} 42 1700000000999\n"
        );
        let batch = parse_text_exposition(
            payload.as_bytes(),
            None,
            false,
            1000,
            true,
            &ScrapeParseLimits::default(),
            65_536,
        )
        .unwrap();
        let samples = batch.all_samples_cloned();
        assert_eq!(samples.len(), 8);

        assert_eq!(
            metric_name(&samples[0].labels),
            Some("very_long_prometheus_metric_name_for_simd_scan")
        );
        assert_eq!(
            get_label(&samples[0].labels, "escaped_label_name"),
            Some("prefix_exceeding_sixteen_bytes_with_\"quote\"_and_\\slash\\_and_\nnewline")
        );
        assert_eq!(
            get_label(&samples[0].labels, "utf8_city"),
            Some("北京市东城区_longer_than_16_bytes")
        );
        assert_eq!(
            get_label(&samples[0].labels, "emoji"),
            Some("🚀🎉🔥_metric_label_value")
        );
        assert_eq!(
            samples[0].value.to_bits(),
            "9007199254740993".parse::<f64>().unwrap().to_bits()
        );
        assert_eq!(samples[0].ts_ms, 1_700_000_000_123);
        assert_eq!(batch.exemplars.len(), 1);
        assert_eq!(batch.exemplars[0].value, 1.5);
        assert_eq!(batch.exemplars[0].ts_ms, 1_700_000_000_500);

        assert_eq!(samples[1].value.to_bits(), 999_999_999_999_999f64.to_bits());
        assert_eq!(samples[1].ts_ms, 1_700_000_000_456);
        assert_eq!(samples[2].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(samples[2].ts_ms, -1_700_000_000_000);
        assert_eq!(samples[3].value.to_bits(), (-0.0f64).to_bits());
        assert!(samples[4].value.is_nan());
        assert_eq!(samples[5].value.to_bits(), f64::INFINITY.to_bits());
        assert_eq!(samples[6].value.to_bits(), f64::NEG_INFINITY.to_bits());
        assert_eq!(metric_name(&samples[7].labels), Some("utf8.metric.名称.😀"));
        assert_eq!(
            get_label(&samples[7].labels, "utf8.键"),
            Some("值\"quoted\"")
        );
        assert_eq!(samples[7].value.to_bits(), 42.0f64.to_bits());

        // Invalid UTF-8 at boundary offsets 0..128 in >= 16-byte payloads MUST fail cleanly.
        for off in 0..128usize {
            let mut bad = vec![b'a'; 160];
            bad[150..].copy_from_slice(b" 1.0 1000\n");
            bad[off] = 0xFE;
            assert!(
                parse_text_exposition(
                    &bad,
                    None,
                    false,
                    1000,
                    true,
                    &ScrapeParseLimits::default(),
                    65_536,
                )
                .is_err(),
                "expected UTF-8 error at offset {off}"
            );
        }
    }
}

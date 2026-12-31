//! Exact Prometheus 3.17.0 HTTP JSON response encoder and zero-copy batch float JSON formatter.
use crate::{
    histogram::FloatHistogram,
    value::{
        Annotations, EvalValue, FPoint, HPoint, Labels, QueryStats, Sample, SampleValue, Series,
    },
};
use anyhow::Result;
use rayon::prelude::*;
use std::io::Write;

/// Zero-allocation float formatter matching Prometheus 3.17.0 `util/jsonutil/marshal.go:MarshalFloat`:
/// `+Inf`, `-Inf`, `NaN`, `-0`, scientific `'e'` when `abs != 0 && (abs < 1e-6 || abs >= 1e21)`,
/// and fixed `'f'` otherwise (exact integers via `itoa`, standard floats via `ryu`/`Display`).
#[inline]
pub fn push_float_go(out: &mut Vec<u8>, v: f64) {
    if v.is_nan() {
        out.extend_from_slice(b"NaN");
        return;
    }
    if v.is_infinite() {
        out.extend_from_slice(if v.is_sign_negative() {
            b"-Inf"
        } else {
            b"+Inf"
        });
        return;
    }
    if v == 0.0 {
        out.extend_from_slice(if v.is_sign_negative() { b"-0" } else { b"0" });
        return;
    }
    let abs = v.abs();
    // Match `jsonutil.MarshalFloat`: switch to `'e'` when `abs < 1e-6 || abs >= 1e21`.
    if !(1e-6..1e21).contains(&abs) {
        push_float_go_exp(out, v);
        return;
    }
    // Exact integer fast path: avoids `.0` suffix via `itoa`.
    if abs < 9_007_199_254_740_992.0 && v.fract() == 0.0 {
        let mut ibuf = itoa::Buffer::new();
        out.extend_from_slice(ibuf.format(v as i64).as_bytes());
        return;
    }
    // Standard finite non-integer range where `ryu` never switches to scientific notation
    // and matches Rust's shortest-decimal `Display` byte-for-byte.
    if (1e-4..1e15).contains(&abs) {
        let mut rbuf = ryu::Buffer::new();
        let s = rbuf.format_finite(v);
        if !s.contains(['e', 'E']) {
            let trimmed = s.strip_suffix(".0").unwrap_or(s);
            out.extend_from_slice(trimmed.as_bytes());
            return;
        }
    }
    let _ = write!(out, "{v}");
}

/// Format finite non-zero float in Go `strconv.FormatFloat(v, 'e', -1, 64)` notation (`1.5e+21`, `1e-07`).
fn push_float_go_exp(out: &mut Vec<u8>, v: f64) {
    let s = format!("{v:e}");
    if let Some((mant, exp)) = s.split_once('e') {
        let exp_i: i32 = exp.parse().unwrap_or(0);
        let sign = if exp_i < 0 { '-' } else { '+' };
        let _ = write!(out, "{mant}e{sign}{:02}", exp_i.abs());
    } else {
        out.extend_from_slice(s.as_bytes());
    }
}

/// Format float matching Prometheus `jsonutil.MarshalFloat` (`'e'` for `<1e-6 || >=1e21`, `'f'` otherwise).
pub fn format_float_go(v: f64) -> String {
    let mut out = Vec::with_capacity(24);
    push_float_go(&mut out, v);
    // SAFETY: `push_float_go` emits strictly ASCII bytes.
    unsafe { String::from_utf8_unchecked(out) }
}

/// Format float matching Go `strconv.FormatFloat(v, 'f', -1, 64)` (always fixed decimal, used by `count_values`).
pub fn format_float_fixed_go(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_owned();
    }
    if v.is_infinite() {
        return if v.is_sign_negative() {
            "-Inf".to_owned()
        } else {
            "+Inf".to_owned()
        };
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0".to_owned()
        } else {
            "0".to_owned()
        };
    }
    let abs = v.abs();
    if abs < 9_007_199_254_740_992.0 && v.fract() == 0.0 {
        return format!("{}", v as i64);
    }
    format!("{v}")
}

/// Format Unix millisecond timestamp as seconds JSON number matching Prometheus (`float64(ts)/1000`).
pub fn push_timestamp_sec(out: &mut Vec<u8>, ts_ms: i64) {
    if ts_ms < 0 {
        out.push(b'-');
        let abs = ts_ms.unsigned_abs();
        let secs = abs / 1000;
        let ms = abs % 1000;
        let mut buf = itoa::Buffer::new();
        out.extend_from_slice(buf.format(secs).as_bytes());
        push_ms_frac(out, ms as u32);
    } else {
        let secs = (ts_ms as u64) / 1000;
        let ms = (ts_ms as u64) % 1000;
        let mut buf = itoa::Buffer::new();
        out.extend_from_slice(buf.format(secs).as_bytes());
        push_ms_frac(out, ms as u32);
    }
}

fn push_ms_frac(out: &mut Vec<u8>, ms: u32) {
    if ms == 0 {
        return;
    }
    out.push(b'.');
    let d1 = b'0' + (ms / 100) as u8;
    let d2 = b'0' + ((ms / 10) % 10) as u8;
    let d3 = b'0' + (ms % 10) as u8;
    out.push(d1);
    if d3 != b'0' {
        out.push(d2);
        out.push(d3);
    } else if d2 != b'0' {
        out.push(d2);
    }
}

#[inline]
pub fn push_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    if zm_core::kernel::is_json_safe(bytes) {
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    }
    for &b in bytes {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\x08' => out.extend_from_slice(b"\\b"),
            b'\x0c' => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0..=0x1f => {
                out.extend_from_slice(format!("\\u{b:04x}").as_bytes());
            }
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

/// Pre-formatted `[<ts_sec>,"` byte prefixes for matrices that share a regular time grid.
/// Avoids redoing integer division + `itoa` across hundreds or thousands of series.
struct TsPrefixTable {
    entries: Vec<(i64, [u8; 24], u8)>,
}

impl TsPrefixTable {
    fn build(ts_iter: impl Iterator<Item = i64>) -> Self {
        let mut entries = Vec::new();
        let mut tmp = Vec::with_capacity(24);
        for ts in ts_iter {
            tmp.clear();
            tmp.push(b'[');
            push_timestamp_sec(&mut tmp, ts);
            tmp.extend_from_slice(b",\"");
            if tmp.len() <= 24 {
                let mut buf = [0u8; 24];
                buf[..tmp.len()].copy_from_slice(&tmp);
                entries.push((ts, buf, tmp.len() as u8));
            }
        }
        Self { entries }
    }

    #[inline]
    fn push_point(&self, out: &mut Vec<u8>, cursor: &mut usize, ts: i64, val: f64) {
        let mut k = *cursor;
        if k < self.entries.len() && self.entries[k].0 == ts {
            let e = &self.entries[k];
            out.extend_from_slice(&e.1[..e.2 as usize]);
            *cursor = k + 1;
        } else {
            while k < self.entries.len() && self.entries[k].0 < ts {
                k += 1;
            }
            if k < self.entries.len() && self.entries[k].0 == ts {
                let e = &self.entries[k];
                out.extend_from_slice(&e.1[..e.2 as usize]);
                *cursor = k + 1;
            } else {
                *cursor = k;
                out.push(b'[');
                push_timestamp_sec(out, ts);
                out.extend_from_slice(b",\"");
            }
        }
        push_float_go(out, val);
        out.extend_from_slice(b"\"]");
    }
}

fn push_labels(out: &mut Vec<u8>, labels: &Labels) {
    out.push(b'{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        push_json_str(out, k);
        out.push(b':');
        push_json_str(out, v);
    }
    out.push(b'}');
}

#[inline]
fn push_float_point(out: &mut Vec<u8>, ts: i64, val: f64) {
    out.push(b'[');
    push_timestamp_sec(out, ts);
    out.extend_from_slice(b",\"");
    push_float_go(out, val);
    out.extend_from_slice(b"\"]");
}

fn push_hist_point(out: &mut Vec<u8>, ts: i64, h: &FloatHistogram) {
    out.push(b'[');
    push_timestamp_sec(out, ts);
    out.extend_from_slice(b",{\"count\":\"");
    push_float_go(out, h.count);
    out.extend_from_slice(b"\",\"sum\":\"");
    push_float_go(out, h.sum);
    out.push(b'"');
    let buckets = h.all_buckets();
    if !buckets.is_empty() {
        out.extend_from_slice(b",\"buckets\":[");
        let mut first = true;
        for b in buckets {
            if b.count == 0.0 {
                continue;
            }
            if !first {
                out.push(b',');
            }
            first = false;
            let boundaries = match (b.lower_inclusive, b.upper_inclusive) {
                (false, true) => b'0',
                (true, false) => b'1',
                (false, false) => b'2',
                (true, true) => b'3',
            };
            out.push(b'[');
            out.push(boundaries);
            out.extend_from_slice(b",\"");
            push_float_go(out, b.lower);
            out.extend_from_slice(b"\",\"");
            push_float_go(out, b.upper);
            out.extend_from_slice(b"\",\"");
            push_float_go(out, b.count);
            out.extend_from_slice(b"\"]");
        }
        out.push(b']');
    }
    out.extend_from_slice(b"}]");
}

pub fn format_error_json(kind: &str, msg: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + kind.len() + msg.len());
    out.extend_from_slice(b"{\"status\":\"error\",\"errorType\":");
    push_json_str(&mut out, kind);
    out.extend_from_slice(b",\"error\":");
    push_json_str(&mut out, msg);
    out.push(b'}');
    out
}

pub fn format_eval_json(
    val: &EvalValue,
    annos: &Annotations,
    expr_text: &str,
    stats: Option<&QueryStats>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(b"{\"status\":\"success\",\"data\":{\"resultType\":");
    match val {
        EvalValue::Vector(samples) => {
            out.extend_from_slice(b"\"vector\",\"result\":[");
            for (i, s) in samples.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                push_sample(&mut out, s);
            }
            out.push(b']');
        }
        EvalValue::Matrix(series) => {
            let total_points: usize = series
                .iter()
                .map(|s| s.floats.len() + s.histograms.len() * 4)
                .sum();
            let ts_table = if series.len() >= 4 {
                series
                    .iter()
                    .find(|s| !s.floats.is_empty())
                    .map(|s| TsPrefixTable::build(s.floats.iter().map(|p| p.ts)))
            } else {
                None
            };
            out.reserve(64 + series.len() * 128 + total_points * 30);
            out.extend_from_slice(b"\"matrix\",\"result\":[");
            if series.len() >= 64 && total_points >= 16_384 {
                let chunks: Vec<Vec<u8>> = series
                    .par_chunks(64)
                    .map(|chunk| {
                        let est: usize = chunk
                            .iter()
                            .map(|s| 128 + (s.floats.len() + s.histograms.len() * 4) * 30)
                            .sum();
                        let mut local = Vec::with_capacity(est);
                        for (i, s) in chunk.iter().enumerate() {
                            if i > 0 {
                                local.push(b',');
                            }
                            push_series(&mut local, s, ts_table.as_ref());
                        }
                        local
                    })
                    .collect();
                for (i, chunk) in chunks.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(chunk);
                }
            } else {
                for (i, s) in series.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    push_series(&mut out, s, ts_table.as_ref());
                }
            }
            out.push(b']');
        }
        EvalValue::Scalar(ts, v) => {
            out.extend_from_slice(b"\"scalar\",\"result\":");
            push_float_point(&mut out, *ts, *v);
        }
        EvalValue::String(ts, s) => {
            out.extend_from_slice(b"\"string\",\"result\":[");
            push_timestamp_sec(&mut out, *ts);
            out.push(b',');
            push_json_str(&mut out, s);
            out.push(b']');
        }
    }
    if let Some(st) = stats {
        out.extend_from_slice(b",\"stats\":{\"timings\":{\"evalTotalTime\":");
        out.extend_from_slice(format!("{:.9}", st.eval_total_time_secs).as_bytes());
        out.extend_from_slice(
            b",\"resultSortTime\":0,\"queryPreparationTime\":0,\"innerEvalTime\":",
        );
        out.extend_from_slice(format!("{:.9}", st.eval_total_time_secs).as_bytes());
        out.extend_from_slice(b",\"execQueueTime\":0,\"execTotalTime\":");
        out.extend_from_slice(format!("{:.9}", st.exec_total_time_secs).as_bytes());
        out.extend_from_slice(b"},\"samples\":{\"totalQueryableSamples\":");
        let mut ibuf = itoa::Buffer::new();
        out.extend_from_slice(ibuf.format(st.total_queryable_samples).as_bytes());
        out.extend_from_slice(b",\"samplesRead\":");
        out.extend_from_slice(ibuf.format(st.samples_read).as_bytes());
        out.extend_from_slice(b",\"seriesTouched\":");
        out.extend_from_slice(ibuf.format(st.series_touched).as_bytes());
        out.extend_from_slice(b",\"peakSamples\":");
        out.extend_from_slice(ibuf.format(st.peak_samples).as_bytes());
        out.extend_from_slice(b"}}");
    }
    out.push(b'}');
    let (warnings, infos) = annos.render(expr_text);
    if !warnings.is_empty() {
        out.extend_from_slice(b",\"warnings\":[");
        for (i, w) in warnings.iter().take(10).enumerate() {
            if i > 0 {
                out.push(b',');
            }
            push_json_str(&mut out, w);
        }
        out.push(b']');
    }
    if !infos.is_empty() {
        out.extend_from_slice(b",\"infos\":[");
        for (i, info) in infos.iter().take(10).enumerate() {
            if i > 0 {
                out.push(b',');
            }
            push_json_str(&mut out, info);
        }
        out.push(b']');
    }
    out.push(b'}');
    out
}

fn push_sample(out: &mut Vec<u8>, s: &Sample) {
    out.extend_from_slice(b"{\"metric\":");
    push_labels(out, &s.metric);
    match &s.value {
        SampleValue::Float(v) => {
            out.extend_from_slice(b",\"value\":");
            push_float_point(out, s.ts, *v);
        }
        SampleValue::Histogram(h) => {
            out.extend_from_slice(b",\"histogram\":");
            push_hist_point(out, s.ts, h);
        }
    }
    out.push(b'}');
}

fn push_series(out: &mut Vec<u8>, s: &Series, ts_table: Option<&TsPrefixTable>) {
    out.extend_from_slice(b"{\"metric\":");
    push_labels(out, &s.metric);
    if !s.floats.is_empty() {
        out.extend_from_slice(b",\"values\":[");
        if let Some(tbl) = ts_table {
            let mut cursor = 0usize;
            for (i, p) in s.floats.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                tbl.push_point(out, &mut cursor, p.ts, p.val);
            }
        } else {
            for (i, p) in s.floats.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                push_float_point(out, p.ts, p.val);
            }
        }
        out.push(b']');
    }
    if !s.histograms.is_empty() {
        out.extend_from_slice(b",\"histograms\":[");
        for (i, h) in s.histograms.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            push_hist_point(out, h.ts, &h.hist);
        }
        out.push(b']');
    }
    out.push(b'}');
}

/// Zero-copy direct-to-JSON encoder for Rust batch float pushdown results!
/// Eliminates the old `Rust encode -> Go decode -> Go encodeFloats -> C.CString -> Rust copy` pipeline.
pub fn encode_batch_floats_json(
    rows: &mut [(Vec<u8>, Vec<[u64; 2]>)],
    matrix: bool,
) -> Result<Vec<u8>> {
    if matrix {
        rows.sort_by(|a, b| compare_canonical_keys(&a.0, &b.0));
    }
    let total_points: usize = rows.iter().map(|(_, pts)| pts.len()).sum();
    let ts_table = if matrix && rows.len() >= 4 {
        rows.iter()
            .find(|(_, pts)| !pts.is_empty())
            .map(|(_, pts)| TsPrefixTable::build(pts.iter().map(|&[ts, _]| ts as i64)))
    } else {
        None
    };
    let est: usize = 64
        + rows
            .iter()
            .map(|(k, pts)| k.len() + pts.len() * 32 + 48)
            .sum::<usize>();
    let mut out = Vec::with_capacity(est);
    out.extend_from_slice(b"{\"status\":\"success\",\"data\":{\"result\":[");
    if matrix && rows.len() >= 64 && total_points >= 16_384 {
        let chunks: Result<Vec<Vec<u8>>> = rows
            .par_chunks(64)
            .map(|chunk| {
                let c_est: usize = chunk
                    .iter()
                    .map(|(k, pts)| k.len() + pts.len() * 32 + 48)
                    .sum();
                let mut local = Vec::with_capacity(c_est);
                for (i, (key, pts)) in chunk.iter().enumerate() {
                    if i > 0 {
                        local.push(b',');
                    }
                    local.extend_from_slice(b"{\"metric\":");
                    push_canonical_key_json(&mut local, key)?;
                    local.extend_from_slice(b",\"values\":[");
                    if let Some(tbl) = ts_table.as_ref() {
                        let mut cursor = 0usize;
                        for (j, &[ts, bits]) in pts.iter().enumerate() {
                            if j > 0 {
                                local.push(b',');
                            }
                            tbl.push_point(
                                &mut local,
                                &mut cursor,
                                ts as i64,
                                f64::from_bits(bits),
                            );
                        }
                    } else {
                        for (j, &[ts, bits]) in pts.iter().enumerate() {
                            if j > 0 {
                                local.push(b',');
                            }
                            push_float_point(&mut local, ts as i64, f64::from_bits(bits));
                        }
                    }
                    local.extend_from_slice(b"]}");
                }
                Ok(local)
            })
            .collect();
        for (i, chunk) in chunks?.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(chunk);
        }
    } else {
        for (i, (key, pts)) in rows.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            if !matrix && pts.len() != 1 {
                anyhow::bail!("non-scalar instant row in batch output");
            }
            out.extend_from_slice(b"{\"metric\":");
            push_canonical_key_json(&mut out, key)?;
            if matrix {
                out.extend_from_slice(b",\"values\":[");
                if let Some(tbl) = ts_table.as_ref() {
                    let mut cursor = 0usize;
                    for (j, &[ts, bits]) in pts.iter().enumerate() {
                        if j > 0 {
                            out.push(b',');
                        }
                        tbl.push_point(&mut out, &mut cursor, ts as i64, f64::from_bits(bits));
                    }
                } else {
                    for (j, &[ts, bits]) in pts.iter().enumerate() {
                        if j > 0 {
                            out.push(b',');
                        }
                        push_float_point(&mut out, ts as i64, f64::from_bits(bits));
                    }
                }
                out.extend_from_slice(b"]}");
            } else {
                out.extend_from_slice(b",\"value\":");
                let [ts, bits] = pts[0];
                push_float_point(&mut out, ts as i64, f64::from_bits(bits));
                out.push(b'}');
            }
        }
    }
    if matrix {
        out.extend_from_slice(b"],\"resultType\":\"matrix\"}}");
    } else {
        out.extend_from_slice(b"],\"resultType\":\"vector\"}}");
    }
    Ok(out)
}

fn push_canonical_key_json(out: &mut Vec<u8>, mut key: &[u8]) -> Result<()> {
    out.push(b'{');
    let mut first = true;
    while !key.is_empty() {
        anyhow::ensure!(key.len() >= 4, "truncated canonical key");
        let nk = u16::from_le_bytes([key[0], key[1]]) as usize;
        let nv = u16::from_le_bytes([key[2], key[3]]) as usize;
        anyhow::ensure!(key.len() >= 4 + nk + nv, "truncated label payload");
        let k = std::str::from_utf8(&key[4..4 + nk])?;
        let v = std::str::from_utf8(&key[4 + nk..4 + nk + nv])?;
        if !first {
            out.push(b',');
        }
        first = false;
        push_json_str(out, k);
        out.push(b':');
        push_json_str(out, v);
        key = &key[4 + nk + nv..];
    }
    out.push(b'}');
    Ok(())
}

/// Compare two canonical label keys in exact Prometheus `labels.Compare` lexicographical order.
pub fn compare_canonical_keys(mut a: &[u8], mut b: &[u8]) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    while !a.is_empty() && !b.is_empty() {
        let an = u16::from_le_bytes([a[0], a[1]]) as usize;
        let av = u16::from_le_bytes([a[2], a[3]]) as usize;
        let bn = u16::from_le_bytes([b[0], b[1]]) as usize;
        let bv = u16::from_le_bytes([b[2], b[3]]) as usize;
        let ak = &a[4..4 + an];
        let bk = &b[4..4 + bn];
        match ak.cmp(bk) {
            Ordering::Equal => {}
            ord => return ord,
        }
        let aval = &a[4 + an..4 + an + av];
        let bval = &b[4 + bn..4 + bn + bv];
        match aval.cmp(bval) {
            Ordering::Equal => {}
            ord => return ord,
        }
        a = &a[4 + an + av..];
        b = &b[4 + bn + bv..];
    }
    a.is_empty().cmp(&b.is_empty()).reverse()
}

// --- Round-trip PromQL AST formatter ---

/// Format a parsed PromQL AST back to valid PromQL source text.
pub fn format_expr(expr: &crate::ast::Expr) -> String {
    let mut out = String::new();
    write_expr(&mut out, expr);
    out
}

fn is_legacy_ident(s: &str, allow_colon: bool) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == b'_' || (allow_colon && first == b':')) {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || (allow_colon && b == b':'))
}

fn write_label_name(out: &mut String, name: &str) {
    if is_legacy_ident(name, false) {
        out.push_str(name);
    } else {
        out.push_str(&crate::value::go_quote_bytes(name.as_bytes()));
    }
}

fn write_label_list(out: &mut String, labels: &[String]) {
    out.push('(');
    for (i, l) in labels.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        write_label_name(out, l);
    }
    out.push(')');
}

fn format_duration_ms(ms: i64) -> String {
    if ms == 0 {
        return "0s".to_owned();
    }
    let mut out = String::new();
    let mut rem = if ms < 0 {
        out.push('-');
        ms.unsigned_abs()
    } else {
        ms as u64
    };
    for (unit, mul) in [
        ("y", 365 * 24 * 3600 * 1000u64),
        ("w", 7 * 24 * 3600 * 1000),
        ("d", 24 * 3600 * 1000),
        ("h", 3600 * 1000),
        ("m", 60 * 1000),
        ("s", 1000),
        ("ms", 1),
    ] {
        if rem >= mul {
            let n = rem / mul;
            rem %= mul;
            out.push_str(&n.to_string());
            out.push_str(unit);
        }
    }
    out
}

fn write_dur_node(out: &mut String, node: &crate::ast::DurNode) {
    use crate::ast::{DurNode, DurOp};
    match node {
        DurNode::ConstSecs(v) => out.push_str(&format_float_go(*v)),
        DurNode::Step => out.push_str("step()"),
        DurNode::Range => out.push_str("range()"),
        DurNode::Neg(inner) => {
            out.push_str("-(");
            write_dur_node(out, inner);
            out.push(')');
        }
        DurNode::MinOf(args) => {
            out.push_str("min_of(");
            for (i, a) in args.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_dur_node(out, a);
            }
            out.push(')');
        }
        DurNode::MaxOf(args) => {
            out.push_str("max_of(");
            for (i, a) in args.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_dur_node(out, a);
            }
            out.push(')');
        }
        DurNode::Bin { op, lhs, rhs } => {
            out.push('(');
            write_dur_node(out, lhs);
            out.push(' ');
            out.push_str(match op {
                DurOp::Add => "+",
                DurOp::Sub => "-",
                DurOp::Mul => "*",
                DurOp::Div => "/",
                DurOp::Mod => "%",
                DurOp::Pow => "^",
            });
            out.push(' ');
            write_dur_node(out, rhs);
            out.push(')');
        }
    }
}

fn write_dur_expr(out: &mut String, ms: i64, dyn_expr: Option<&crate::ast::DurationExpr>) {
    match dyn_expr {
        Some(crate::ast::DurationExpr::Dynamic(node)) => write_dur_node(out, node),
        Some(crate::ast::DurationExpr::ConstMs(c)) => out.push_str(&format_duration_ms(*c)),
        None => out.push_str(&format_duration_ms(ms)),
    }
}

fn write_vector_selector_core(out: &mut String, vs: &crate::ast::VectorSelector) {
    let prefix = !vs.name.is_empty() && is_legacy_ident(&vs.name, true);
    if prefix {
        out.push_str(&vs.name);
    }
    let mut emitted = 0usize;
    let mut body = String::new();
    for m in &vs.matchers {
        if prefix
            && m.name == "__name__"
            && m.op == crate::matcher::MatchOp::Equal as u8
            && m.value == vs.name
        {
            continue;
        }
        if emitted > 0 {
            body.push(',');
        }
        write_label_name(&mut body, &m.name);
        if let Ok(op) = m.match_op() {
            body.push_str(op.as_str());
        }
        body.push_str(&crate::value::go_quote_bytes(m.value.as_bytes()));
        emitted += 1;
    }
    if emitted > 0 || !prefix {
        out.push('{');
        out.push_str(&body);
        out.push('}');
    }
}

fn write_at_and_offset(
    out: &mut String,
    timestamp_ms: Option<i64>,
    start_or_end: Option<crate::ast::StartOrEnd>,
    has_offset: bool,
    offset_ms: i64,
    offset_expr: Option<&crate::ast::DurationExpr>,
) {
    if has_offset {
        out.push_str(" offset ");
        if let Some(crate::ast::DurationExpr::Dynamic(node)) = offset_expr {
            out.push('(');
            write_dur_node(out, node);
            out.push(')');
        } else {
            out.push_str(&format_duration_ms(offset_ms));
        }
    }
    match (timestamp_ms, start_or_end) {
        (Some(ts), _) => {
            out.push_str(" @ ");
            let mut ts_buf = Vec::with_capacity(24);
            push_timestamp_sec(&mut ts_buf, ts);
            out.push_str(std::str::from_utf8(&ts_buf).unwrap_or("0"));
        }
        (None, Some(crate::ast::StartOrEnd::Start)) => out.push_str(" @ start()"),
        (None, Some(crate::ast::StartOrEnd::End)) => out.push_str(" @ end()"),
        (None, None) => {}
    }
}

fn write_expr(out: &mut String, expr: &crate::ast::Expr) {
    use crate::ast::{Expr, MatchCardinality, UnaryOp};
    match expr {
        Expr::NumberLiteral(v, _) => {
            if v.is_infinite() && v.is_sign_positive() {
                out.push_str("Inf");
            } else {
                out.push_str(&format_float_go(*v));
            }
        }
        Expr::StringLiteral(_, raw, _) => out.push_str(&crate::value::go_quote_bytes(raw)),
        Expr::Paren(inner, _) => {
            out.push('(');
            write_expr(out, inner);
            out.push(')');
        }
        Expr::Unary { op, expr, .. } => {
            out.push(match op {
                UnaryOp::Add => '+',
                UnaryOp::Sub => '-',
            });
            let wrap = matches!(expr.as_ref(), Expr::Binary { .. } | Expr::Unary { .. });
            if wrap {
                out.push('(');
            }
            write_expr(out, expr);
            if wrap {
                out.push(')');
            }
        }
        Expr::VectorSelector(vs) => {
            write_vector_selector_core(out, vs);
            write_at_and_offset(
                out,
                vs.timestamp_ms,
                vs.start_or_end,
                vs.has_offset,
                vs.offset_ms,
                vs.offset_expr.as_ref(),
            );
            if vs.anchored {
                out.push_str(" anchored");
            }
            if vs.smoothed {
                out.push_str(" smoothed");
            }
        }
        Expr::MatrixSelector(ms) => {
            write_vector_selector_core(out, &ms.vector);
            out.push('[');
            write_dur_expr(out, ms.range_ms, ms.range_expr.as_ref());
            out.push(']');
            write_at_and_offset(
                out,
                ms.vector.timestamp_ms,
                ms.vector.start_or_end,
                ms.vector.has_offset,
                ms.vector.offset_ms,
                ms.vector.offset_expr.as_ref(),
            );
            if ms.vector.anchored {
                out.push_str(" anchored");
            }
            if ms.vector.smoothed {
                out.push_str(" smoothed");
            }
        }
        Expr::Subquery(sq) => {
            let wrap = matches!(sq.expr.as_ref(), Expr::Binary { .. } | Expr::Unary { .. });
            if wrap {
                out.push('(');
            }
            write_expr(out, &sq.expr);
            if wrap {
                out.push(')');
            }
            out.push('[');
            write_dur_expr(out, sq.range_ms, sq.range_expr.as_ref());
            out.push(':');
            if sq.step_ms > 0 || sq.step_expr.is_some() {
                write_dur_expr(out, sq.step_ms, sq.step_expr.as_ref());
            }
            out.push(']');
            write_at_and_offset(
                out,
                sq.timestamp_ms,
                sq.start_or_end,
                sq.has_offset,
                sq.offset_ms,
                sq.offset_expr.as_ref(),
            );
        }
        Expr::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            let wrap_lhs = matches!(lhs.as_ref(), Expr::Binary { .. })
                || (*op == crate::ast::BinOp::Pow
                    && (matches!(lhs.as_ref(), Expr::Unary { .. })
                        || matches!(
                            lhs.as_ref(),
                            Expr::NumberLiteral(v, _)
                                if v.is_sign_negative() || (v.is_infinite() && v.is_sign_positive())
                        )));
            if wrap_lhs {
                out.push('(');
            }
            write_expr(out, lhs);
            if wrap_lhs {
                out.push(')');
            }
            out.push(' ');
            out.push_str(op.as_str());
            if *return_bool {
                out.push_str(" bool");
            }
            if let Some(m) = matching {
                let emit_on_ign = m.on
                    || !m.matching_labels.is_empty()
                    || matches!(
                        m.card,
                        MatchCardinality::ManyToOne | MatchCardinality::OneToMany
                    );
                if emit_on_ign {
                    out.push_str(if m.on { " on" } else { " ignoring" });
                    write_label_list(out, &m.matching_labels);
                }
                match m.card {
                    MatchCardinality::ManyToOne => {
                        out.push_str(" group_left");
                        if !m.include.is_empty() {
                            write_label_list(out, &m.include);
                        }
                    }
                    MatchCardinality::OneToMany => {
                        out.push_str(" group_right");
                        if !m.include.is_empty() {
                            write_label_list(out, &m.include);
                        }
                    }
                    _ => {}
                }
            }
            out.push(' ');
            let wrap_rhs = matches!(rhs.as_ref(), Expr::Binary { .. });
            if wrap_rhs {
                out.push('(');
            }
            write_expr(out, rhs);
            if wrap_rhs {
                out.push(')');
            }
        }
        Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            ..
        } => {
            out.push_str(op.as_str());
            if *without {
                out.push_str(" without");
                write_label_list(out, grouping);
            } else if !grouping.is_empty() {
                out.push_str(" by");
                write_label_list(out, grouping);
            }
            out.push('(');
            if let Some(p) = param {
                write_expr(out, p);
                out.push_str(", ");
            }
            write_expr(out, expr);
            out.push(')');
        }
        Expr::Call { func, args, .. } => {
            out.push_str(func);
            out.push('(');
            for (i, a) in args.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_expr(out, a);
            }
            out.push(')');
        }
    }
}

// Keep unused imports clean
#[allow(dead_code)]
fn _touch(_: FPoint, _: HPoint) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_float_go_matches_prometheus_jsonutil_marshal() {
        let cases = [
            (0.0, "0"),
            (-0.0, "-0"),
            (1.0, "1"),
            (-1.0, "-1"),
            (42.0, "42"),
            (300100.0, "300100"),
            (9_007_199_254_740_991.0, "9007199254740991"),
            (-9_007_199_254_740_991.0, "-9007199254740991"),
            (0.5, "0.5"),
            (0.0001, "0.0001"),
            (1e-5, "0.00001"),
            (1e-6, "0.000001"),
            (9.999999e-7, "9.999999e-07"),
            (1e-7, "1e-07"),
            (1e-12, "1e-12"),
            (1e-300, "1e-300"),
            (5e-324, "5e-324"),
            (59.48724921107605, "59.48724921107605"),
            (1000.6510067114095, "1000.6510067114095"),
            (9000105.353127275, "9000105.353127275"),
            (1e15, "1000000000000000"),
            (1e16, "10000000000000000"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (1.6666666666666668e+298, "1.6666666666666668e+298"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "+Inf"),
            (f64::NEG_INFINITY, "-Inf"),
        ];
        for (v, expected) in cases {
            assert_eq!(format_float_go(v), expected, "mismatch for {v:?}");
        }
    }
}

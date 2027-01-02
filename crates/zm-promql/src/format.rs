//! Prometheus 3.17.0 HTTP JSON response encoder, direct `SeriesBatch` JSON serializer,
//! Go-compatible float/string formatters, and PromQL AST round-trip formatter.
use crate::{
    ast::{
        BinOp, DurNode, DurationExpr, Expr, MatchCardinality as MC, StartOrEnd, UnaryOp,
        VectorSelector,
    },
    eval::SeriesBatch,
    histogram::FloatHistogram,
    value::{Annotations, CatalogView, QueryStats, Series, decode_canonical_entry},
};
use anyhow::{Result, bail};
use hashbrown::HashMap;
use rayon::prelude::*;
use std::{cmp::Ordering, fmt::Write as _, io::Write};

fn push_sci_go(out: &mut Vec<u8>, v: f64) {
    let mut stack = [0u8; 40];
    let mut w = &mut stack[..];
    let _ = write!(w, "{v:e}");
    let len = 40 - w.len();
    let bytes = &stack[..len];
    let Some(ep) = bytes.iter().position(|&b| b == b'e') else {
        return out.extend_from_slice(bytes);
    };
    let (sign, digits) = match bytes.get(ep + 1) {
        Some(&c @ (b'-' | b'+')) => (c, &bytes[ep + 2..]),
        _ => (b'+', &bytes[ep + 1..]),
    };
    out.extend_from_slice(&bytes[..ep]);
    out.extend_from_slice(&[b'e', sign]);
    if digits.len() == 1 {
        out.push(b'0');
    }
    out.extend_from_slice(digits);
}
fn push_float_mode(out: &mut Vec<u8>, v: f64, mode: u8) {
    if v.is_nan() {
        return out.extend_from_slice(b"NaN");
    } else if v.is_infinite() {
        return out.extend_from_slice(if v.is_sign_negative() {
            b"-Inf"
        } else {
            b"+Inf"
        });
    } else if v == 0.0 {
        return out.extend_from_slice(if v.is_sign_negative() { b"-0" } else { b"0" });
    }
    let abs = v.abs();
    match mode {
        0 if !(1e-6..1e21).contains(&abs) => return push_sci_go(out, v),
        2 if !(1e-4..1e6).contains(&abs) => return push_sci_go(out, v),
        2 => return drop(write!(out, "{v}")),
        _ => {}
    }
    if abs < 9_007_199_254_740_992.0 && v.fract() == 0.0 {
        return out.extend_from_slice(itoa::Buffer::new().format(v as i64).as_bytes());
    }
    if mode == 0 && (1e-4..1e15).contains(&abs) {
        let mut rbuf = ryu::Buffer::new();
        let s = rbuf.format_finite(v);
        if !s.contains(['e', 'E']) {
            return out.extend_from_slice(s.strip_suffix(".0").unwrap_or(s).as_bytes());
        }
    }
    let _ = write!(out, "{v}");
}
#[inline]
pub fn push_float_go(out: &mut Vec<u8>, v: f64) {
    push_float_mode(out, v, 0);
}
pub(crate) fn push_float_fixed_go(out: &mut Vec<u8>, v: f64) {
    push_float_mode(out, v, 1);
}
fn ascii_string(f: impl FnOnce(&mut Vec<u8>)) -> String {
    let mut out = Vec::with_capacity(24);
    f(&mut out);
    // SAFETY: callers emit strictly ASCII bytes.
    unsafe { String::from_utf8_unchecked(out) }
}
pub fn format_float_go(v: f64) -> String {
    ascii_string(|o| push_float_go(o, v))
}
pub fn format_float_fixed_go(v: f64) -> String {
    ascii_string(|o| push_float_fixed_go(o, v))
}
pub(crate) fn format_go_g(v: f64) -> String {
    ascii_string(|o| push_float_mode(o, v, 2))
}
pub(crate) fn format_go_2g(v: f64) -> String {
    fn trim(t: &str) -> &str {
        if !t.contains('.') {
            return t;
        }
        t.trim_end_matches('0').trim_end_matches('.')
    }
    if !v.is_finite() || v == 0.0 {
        return format_go_g(v);
    }
    let s = format!("{v:.1e}");
    let Some((m, e)) = s.split_once('e') else {
        return format_go_g(v);
    };
    let ei: i32 = e.parse().unwrap_or(0);
    if (-4..2).contains(&ei) {
        let d = format!("{}", s.parse::<f64>().unwrap_or(v));
        trim(&d).to_owned()
    } else {
        let sign = if ei < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", trim(m), ei.abs())
    }
}
pub(crate) fn go_quote_bytes(bytes: &[u8]) -> String {
    let (mut out, mut i) = (String::with_capacity(bytes.len() + 2), 0);
    out.push('"');
    while i < bytes.len() {
        let n = std::str::from_utf8(&bytes[i..]).map_or_else(|e| e.valid_up_to(), str::len);
        for ch in std::str::from_utf8(&bytes[i..i + n]).unwrap().chars() {
            if let Some(k) = "\"\\\x07\x08\x0c\n\r\t\x0b".find(ch) {
                let _ = write!(out, "\\{}", b"\"\\abfnrtv"[k] as char);
            } else if (ch as u32) < 0x20 || ch == '\x7f' {
                let _ = write!(out, "\\x{:02x}", ch as u32);
            } else {
                out.push(ch);
            }
        }
        i += n;
        if i < bytes.len() {
            let _ = write!(out, "\\x{:02x}", bytes[i]);
            i += 1;
        }
    }
    out.push('"');
    out
}
pub fn push_timestamp_sec(out: &mut Vec<u8>, ts_ms: i64) {
    if ts_ms < 0 {
        out.push(b'-');
    }
    let abs = ts_ms.unsigned_abs();
    out.extend_from_slice(itoa::Buffer::new().format(abs / 1000).as_bytes());
    let ms = (abs % 1000) as u32;
    if ms != 0 {
        let (d1, d2, d3) = ((ms / 100) as u8, ((ms / 10) % 10) as u8, (ms % 10) as u8);
        let d = [b'.', b'0' + d1, b'0' + d2, b'0' + d3];
        let n = 2 + usize::from(d2 != 0 || d3 != 0) + usize::from(d3 != 0);
        out.extend_from_slice(&d[..n]);
    }
}
#[inline]
pub fn push_json_str(out: &mut Vec<u8>, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    let bytes = s.as_bytes();
    if zm_core::kernel::is_json_safe(bytes) {
        out.extend_from_slice(bytes);
        return out.push(b'"');
    }
    for &b in bytes {
        if let Some(k) = b"\"\\\x08\x0c\n\r\t".iter().position(|&c| c == b) {
            out.extend_from_slice(&[b'\\', b"\"\\bfnrt"[k]]);
        } else if b < 0x20 {
            let (hi, lo) = (HEX[(b >> 4) as usize], HEX[(b & 15) as usize]);
            out.extend_from_slice(&[b'\\', b'u', b'0', b'0', hi, lo]);
        } else {
            out.push(b);
        }
    }
    out.push(b'"');
}
type B = Vec<u8>;
struct TsPrefixTable(Vec<(i64, [u8; 24], u8)>);
impl TsPrefixTable {
    fn build(ts_iter: impl Iterator<Item = i64>) -> Self {
        let (mut entries, mut tmp) = (Vec::new(), Vec::with_capacity(24));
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
        Self(entries)
    }
    fn push_at(tbl: Option<&Self>, out: &mut B, idx: usize, ts: i64, val: f64) {
        if let Some(e) = tbl.and_then(|t| t.0.get(idx))
            && e.0 == ts
        {
            out.extend_from_slice(&e.1[..e.2 as usize]);
            push_float_go(out, val);
            out.extend_from_slice(b"\"]");
        } else {
            push_float_point(out, ts, val);
        }
    }
    fn push_scan(tbl: Option<&Self>, out: &mut B, cur: &mut usize, ts: i64, val: f64) {
        if let Some(t) = tbl {
            while *cur < t.0.len() && t.0[*cur].0 < ts {
                *cur += 1;
            }
            let hit = t.0.get(*cur).is_some_and(|e| e.0 == ts);
            Self::push_at(Some(t), out, *cur, ts, val);
            *cur += usize::from(hit);
        } else {
            push_float_point(out, ts, val);
        }
    }
}
fn push_float_point(out: &mut B, ts: i64, val: f64) {
    out.push(b'[');
    push_timestamp_sec(out, ts);
    out.extend_from_slice(b",\"");
    push_float_go(out, val);
    out.extend_from_slice(b"\"]");
}
fn push_arr<T>(o: &mut B, p: &[u8], it: impl Iterator<Item = T>, mut f: impl FnMut(&mut B, T)) {
    let mut first = true;
    for x in it {
        o.extend_from_slice(if first { p } else { b"," });
        first = false;
        f(o, x);
    }
    if !first {
        o.push(b']');
    }
}
fn push_hist_point(out: &mut B, ts: i64, h: &FloatHistogram) {
    out.push(b'[');
    push_timestamp_sec(out, ts);
    out.extend_from_slice(b",{\"count\":\"");
    push_float_go(out, h.count);
    out.extend_from_slice(b"\",\"sum\":\"");
    push_float_go(out, h.sum);
    out.push(b'"');
    let bs = h.all_buckets();
    push_arr(out, b",\"buckets\":[", bs.into_iter(), |o, b| {
        let rule = b"2013"[usize::from(b.lower_inclusive) * 2 + usize::from(b.upper_inclusive)];
        o.extend_from_slice(&[b'[', rule, b',', b'"']);
        push_float_go(o, b.lower);
        o.extend_from_slice(b"\",\"");
        push_float_go(o, b.upper);
        o.extend_from_slice(b"\",\"");
        push_float_go(o, b.count);
        o.extend_from_slice(b"\"]");
    });
    out.extend_from_slice(b"}]");
}
type EnvelopeMeta<'a> = (Option<&'a Annotations>, &'a str, Option<&'a QueryStats>);
fn push_stats_and_annos(out: &mut B, (annos, expr, stats): EnvelopeMeta<'_>) {
    if let Some(st) = stats {
        let (ev, ex) = (st.eval_total_time_secs, st.exec_total_time_secs);
        let (tq, sr) = (st.total_queryable_samples, st.samples_read);
        let (stc, pk) = (st.series_touched, st.peak_samples);
        let _ = write!(
            out,
            ",\"stats\":{{\"timings\":{{\"evalTotalTime\":{ev:.9},\"resultSortTime\":0,\"queryPreparationTime\":0,\"innerEvalTime\":{ev:.9},\"execQueueTime\":0,\"execTotalTime\":{ex:.9}}},\"samples\":{{\"totalQueryableSamples\":{tq},\"samplesRead\":{sr},\"seriesTouched\":{stc},\"peakSamples\":{pk}}}}}"
        );
    }
    out.push(b'}');
    if let Some(a) = annos {
        let (w, i) = a.render(expr);
        for (pfx, list) in [(b",\"warnings\":[" as &[u8], &w), (b",\"infos\":[", &i)] {
            push_arr(out, pfx, list.iter().take(10), |o, s| push_json_str(o, s));
        }
    }
    out.push(b'}');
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
fn write_result_envelope<T: Sync>(
    items: &[T],
    (cap, is_range, pts): (usize, bool, usize),
    meta: EnvelopeMeta<'_>,
    encode: impl Fn(&mut Vec<u8>, &T) -> Result<()> + Sync,
) -> Result<Vec<u8>> {
    const PFX: &[u8] = b"{\"status\":\"success\",\"data\":{\"result\":[";
    let push_sl = |dst: &mut Vec<u8>, sl: &[T]| -> Result<()> {
        for (i, item) in sl.iter().enumerate() {
            if i > 0 {
                dst.push(b',');
            }
            encode(dst, item)?;
        }
        Ok(())
    };
    let mut out = if (is_range && items.len() >= 64 && pts >= 16_384)
        || (!is_range && items.len() >= 4_096)
    {
        let chunk_sz = if is_range { 64 } else { 512 };
        let avg_item = (cap / items.len().max(1)).max(96);
        let chunks: Vec<Vec<u8>> = items
            .par_chunks(chunk_sz)
            .map(|ch| {
                let mut local = Vec::with_capacity(ch.len().saturating_mul(avg_item));
                push_sl(&mut local, ch)?;
                Ok(local)
            })
            .collect::<Result<Vec<_>>>()?;
        let body_len: usize =
            chunks.iter().map(Vec::len).sum::<usize>() + chunks.len().saturating_sub(1);
        let mut out = Vec::with_capacity(PFX.len() + body_len + 512);
        out.extend_from_slice(PFX);
        if body_len >= (4 << 20) && chunks.len() >= 4 {
            let start = out.len();
            out.resize(start + body_len, 0);
            let mut rest = &mut out[start..];
            let mut dests = Vec::with_capacity(chunks.len());
            for (i, ch) in chunks.iter().enumerate() {
                if i > 0 {
                    let (comma, tail) = rest.split_at_mut(1);
                    comma[0] = b',';
                    rest = tail;
                }
                let (slot, tail) = rest.split_at_mut(ch.len());
                dests.push(slot);
                rest = tail;
            }
            dests
                .into_par_iter()
                .zip(chunks.into_par_iter())
                .for_each(|(dst, src)| dst.copy_from_slice(&src));
        } else {
            for (i, ch) in chunks.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(ch);
            }
        }
        out
    } else {
        let mut out = Vec::with_capacity(cap);
        out.extend_from_slice(PFX);
        push_sl(&mut out, items)?;
        out
    };
    let rt = if is_range { "matrix" } else { "vector" };
    let _ = write!(out, "],\"resultType\":\"{rt}\"");
    push_stats_and_annos(&mut out, meta);
    Ok(out)
}
pub(crate) fn encode_scalar_or_string_json(
    ts: i64,
    val: Result<f64, &str>,
    annos: &Annotations,
    expr: &str,
    stats: Option<&QueryStats>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.extend_from_slice(b"{\"status\":\"success\",\"data\":{\"resultType\":");
    match val {
        Ok(v) => {
            out.extend_from_slice(b"\"scalar\",\"result\":");
            push_float_point(&mut out, ts, v);
        }
        Err(s) => {
            out.extend_from_slice(b"\"string\",\"result\":[");
            push_timestamp_sec(&mut out, ts);
            out.push(b',');
            push_json_str(&mut out, s);
            out.push(b']');
        }
    }
    push_stats_and_annos(&mut out, (Some(annos), expr, stats));
    out
}
fn push_kv(out: &mut B, first: &mut bool, k: &str, v: &str) {
    if !*first {
        out.push(b',');
    }
    *first = false;
    push_json_str(out, k);
    out.push(b':');
    push_json_str(out, v);
}
pub(crate) fn encode_raw_matrix_json(
    series: &[Series],
    annos: &Annotations,
    expr: &str,
    stats: Option<&QueryStats>,
) -> Vec<u8> {
    let ts_tbl = (series.len() >= 4)
        .then(|| series.iter().find(|s| !s.floats.is_empty()))
        .flatten()
        .map(|s| TsPrefixTable::build(s.floats.iter().map(|p| p.ts)));
    let meta = (Some(annos), expr, stats);
    write_result_envelope(series, (256, true, 0), meta, |out, s| {
        out.extend_from_slice(b"{\"metric\":{");
        let mut first = true;
        s.metric
            .iter()
            .for_each(|(k, v)| push_kv(out, &mut first, k, v));
        out.push(b'}');
        let (mut cur, tbl) = (0, ts_tbl.as_ref());
        push_arr(out, b",\"values\":[", s.floats.iter(), |o, p| {
            TsPrefixTable::push_scan(tbl, o, &mut cur, p.ts, p.val)
        });
        push_arr(out, b",\"histograms\":[", s.histograms.iter(), |o, h| {
            push_hist_point(o, h.ts, &h.hist)
        });
        out.push(b'}');
        Ok(())
    })
    .unwrap()
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_series_batch_json(
    batch: &SeriesBatch,
    catalog: Option<&dyn CatalogView>,
    is_range: bool,
    limit: usize,
    annos: &mut Annotations,
    expr_text: &str,
    stats: Option<&QueryStats>,
) -> Result<Vec<u8>> {
    let (res, kmap) = batch.resolve_all_canonical_keys(catalog);
    let hs = batch.histograms.as_deref().unwrap_or(&[]);
    let hm: HashMap<_, _> = hs.iter().map(|(si, p)| (*si, p.as_slice())).collect();
    let v = &batch.values;
    let has_f = |si| (is_range && v.series_has_any(si)) || (!is_range && v.is_present(si, 0));
    let mut active: Vec<_> = (0..batch.len())
        .filter(|&si| has_f(si) || hm.get(&si).is_some_and(|p| !p.is_empty()))
        .collect();
    if is_range && active.len() > 1 {
        let cmp =
            |&a: &usize, &b: &usize| compare_canonical_keys(res.get(kmap[a]), res.get(kmap[b]));
        if active.len() >= 2_048 {
            active.par_sort_unstable_by(cmp);
        } else {
            active.sort_unstable_by(cmp);
        }
    }
    if limit > 0 && active.len() > limit {
        active.truncate(limit);
        annos.warn("results truncated due to limit");
    }
    let (grid, pts) = (batch.grid, batch.values.total_points());
    let ts_tbl = (is_range && active.len() >= 4)
        .then(|| TsPrefixTable::build((0..grid.count).map(|s| grid.ts(s))));
    let cap = 128
        + res.byte_len()
        + active.len() * 48
        + if is_range {
            pts * 34
        } else {
            active.len() * 32
        };
    let meta = (Some(&*annos), expr_text, stats);
    write_result_envelope(&active, (cap, is_range, pts), meta, |buf, &si| {
        buf.extend_from_slice(b"{\"metric\":");
        push_canonical_key_json(buf, res.get(kmap[si]))?;
        let hpts = hm.get(&si).copied();
        if is_range {
            let mut first = true;
            batch.values.for_each_present(si, |s, v| {
                buf.extend_from_slice(if first { b",\"values\":[" } else { b"," });
                first = false;
                TsPrefixTable::push_at(ts_tbl.as_ref(), buf, s as usize, grid.ts(s as usize), v);
            });
            if !first {
                buf.push(b']');
            }
            let hs = hpts.unwrap_or(&[]);
            push_arr(buf, b",\"histograms\":[", hs.iter(), |o, &(s, ref hp)| {
                push_hist_point(o, grid.ts(s as usize), &hp.hist)
            });
        } else if let Some(v) = batch.values.value_at(si, 0) {
            buf.extend_from_slice(b",\"value\":");
            push_float_point(buf, grid.start_ms, v);
        } else if let Some((_, hp)) = hpts.and_then(|p| p.first()) {
            buf.extend_from_slice(b",\"histogram\":");
            push_hist_point(buf, grid.start_ms, &hp.hist);
        }
        buf.push(b'}');
        Ok(())
    })
}
pub fn encode_batch_floats_json(r: &mut [(Vec<u8>, Vec<[u64; 2]>)], mat: bool) -> Result<Vec<u8>> {
    if mat && r.len() > 1 {
        let cmp = |a: &(Vec<u8>, Vec<[u64; 2]>), b: &(Vec<u8>, Vec<[u64; 2]>)| {
            compare_canonical_keys(&a.0, &b.0)
        };
        if r.len() >= 2_048 {
            r.par_sort_unstable_by(cmp);
        } else {
            r.sort_by(cmp);
        }
    }
    let total_pts: usize = r.iter().map(|(_, p)| p.len()).sum();
    let ts_tbl = (mat && r.len() >= 4)
        .then(|| r.iter().find(|(_, p)| !p.is_empty()))
        .flatten()
        .map(|(_, p)| TsPrefixTable::build(p.iter().map(|&[ts, _]| ts as i64)));
    let mut cap = 64;
    for (k, p) in r.iter() {
        cap += k.len() + p.len() * 32 + 48;
    }
    let meta = (None, "", None);
    write_result_envelope(r, (cap, mat, total_pts), meta, |buf, (key, pts)| {
        if !mat && pts.len() != 1 {
            bail!("non-scalar instant row in batch output");
        }
        buf.extend_from_slice(b"{\"metric\":");
        push_canonical_key_json(buf, key)?;
        if mat && pts.is_empty() {
            buf.extend_from_slice(b",\"values\":[]");
        } else if mat {
            let (mut cur, tbl) = (0, ts_tbl.as_ref());
            push_arr(buf, b",\"values\":[", pts.iter(), |o, &[t, b]| {
                TsPrefixTable::push_scan(tbl, o, &mut cur, t as i64, f64::from_bits(b))
            });
        } else {
            buf.extend_from_slice(b",\"value\":");
            push_float_point(buf, pts[0][0] as i64, f64::from_bits(pts[0][1]));
        }
        buf.push(b'}');
        Ok(())
    })
}
fn push_canonical_key_json(out: &mut Vec<u8>, mut key: &[u8]) -> Result<()> {
    out.push(b'{');
    let mut first = true;
    while !key.is_empty() {
        let Some((kb, vb, _, rest)) = decode_canonical_entry(key) else {
            bail!("truncated canonical key");
        };
        let (k, v) = (std::str::from_utf8(kb)?, std::str::from_utf8(vb)?);
        push_kv(out, &mut first, k, v);
        key = rest;
    }
    out.push(b'}');
    Ok(())
}
pub fn compare_canonical_keys(mut a: &[u8], mut b: &[u8]) -> Ordering {
    loop {
        match (decode_canonical_entry(a), decode_canonical_entry(b)) {
            (Some((ak, av, _, at)), Some((bk, bv, _, bt))) => match ak.cmp(bk).then(av.cmp(bv)) {
                Ordering::Equal => (a, b) = (at, bt),
                ord => return ord,
            },
            (None, None) => return a.cmp(b),
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
        }
    }
}
pub fn format_expr(expr: &Expr) -> String {
    let mut out = String::new();
    write_expr(&mut out, expr);
    out
}
fn is_legacy_ident(s: &str, colon: bool) -> bool {
    let ok = |c: u8, d: bool| {
        c.is_ascii_alphabetic() || c == b'_' || (colon && c == b':') || (d && c.is_ascii_digit())
    };
    !s.is_empty() && s.bytes().enumerate().all(|(i, c)| ok(c, i > 0))
}
fn write_label_name(out: &mut String, name: &str) {
    if is_legacy_ident(name, false) {
        out.push_str(name);
    } else {
        out.push_str(&go_quote_bytes(name.as_bytes()));
    }
}
fn write_list<T>(out: &mut String, items: &[T], mut f: impl FnMut(&mut String, &T)) {
    out.push('(');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        f(out, item);
    }
    out.push(')');
}
fn format_duration_ms(ms: i64) -> String {
    if ms == 0 {
        return "0s".into();
    }
    let mut out = String::new();
    if ms < 0 {
        out.push('-');
    }
    let mut rem = ms.unsigned_abs();
    const U: [&str; 7] = ["y", "w", "d", "h", "m", "s", "ms"];
    const M: [u64; 7] = [31536000000, 604800000, 86400000, 3600000, 60000, 1000, 1];
    for (u, m) in U.into_iter().zip(M) {
        if rem >= m {
            let _ = write!(out, "{}{u}", rem / m);
            rem %= m;
        }
    }
    out
}
fn write_dur_node(out: &mut String, node: &DurNode) {
    match node {
        DurNode::ConstSecs(v) => out.push_str(&format_float_go(*v)),
        DurNode::Step => out.push_str("step()"),
        DurNode::Range => out.push_str("range()"),
        DurNode::Neg(i) => {
            out.push_str("-(");
            write_dur_node(out, i);
            out.push(')');
        }
        DurNode::MinOf(a) | DurNode::MaxOf(a) => {
            let is_min = matches!(node, DurNode::MinOf(_));
            out.push_str(if is_min { "min_of" } else { "max_of" });
            write_list(out, a, write_dur_node);
        }
        DurNode::Bin { op, lhs, rhs } => {
            out.push('(');
            write_dur_node(out, lhs);
            out.push_str([" + ", " - ", " * ", " / ", " % ", " ^ "][*op as usize]);
            write_dur_node(out, rhs);
            out.push(')');
        }
    }
}
fn write_dur_expr(out: &mut String, ms: i64, dyn_e: Option<&DurationExpr>) {
    match dyn_e {
        Some(DurationExpr::Dynamic(n)) => write_dur_node(out, n),
        Some(DurationExpr::ConstMs(c)) => out.push_str(&format_duration_ms(*c)),
        None => out.push_str(&format_duration_ms(ms)),
    }
}
fn write_vs(out: &mut String, vs: &VectorSelector, range: Option<(i64, Option<&DurationExpr>)>) {
    let pfx = !vs.name.is_empty() && is_legacy_ident(&vs.name, true);
    if pfx {
        out.push_str(&vs.name);
    }
    let mut body = String::new();
    for m in &vs.matchers {
        if pfx && m.name == "__name__" && m.op == 0 && m.value == vs.name {
            continue;
        }
        if !body.is_empty() {
            body.push(',');
        }
        write_label_name(&mut body, &m.name);
        if let Ok(op) = m.match_op() {
            body.push_str(op.as_str());
        }
        body.push_str(&go_quote_bytes(m.value.as_bytes()));
    }
    if !body.is_empty() || !pfx {
        let _ = write!(out, "{{{body}}}");
    }
    if let Some((ms, re)) = range {
        out.push('[');
        write_dur_expr(out, ms, re);
        out.push(']');
    }
    let (at, oe) = ((vs.timestamp_ms, vs.start_or_end), vs.offset_expr.as_ref());
    write_at_offset(out, at, vs.offset_ms, oe);
    if vs.anchored {
        out.push_str(" anchored");
    } else if vs.smoothed {
        out.push_str(" smoothed");
    }
}
type AtMod = (Option<i64>, Option<StartOrEnd>);
fn write_at_offset(out: &mut String, (ts, soe): AtMod, om: i64, oe: Option<&DurationExpr>) {
    if om != 0 || oe.is_some() {
        out.push_str(" offset ");
        if let Some(DurationExpr::Dynamic(n)) = oe {
            out.push('(');
            write_dur_node(out, n);
            out.push(')');
        } else {
            out.push_str(&format_duration_ms(om));
        }
    }
    match (ts, soe) {
        (Some(ts), _) => {
            let s = ascii_string(|b| push_timestamp_sec(b, ts));
            let _ = write!(out, " @ {s}");
        }
        (None, Some(StartOrEnd::Start)) => out.push_str(" @ start()"),
        (None, Some(StartOrEnd::End)) => out.push_str(" @ end()"),
        (None, None) => {}
    }
}
fn write_wrapped(out: &mut String, expr: &Expr, wrap: bool) {
    if wrap {
        out.push('(');
    }
    write_expr(out, expr);
    if wrap {
        out.push(')');
    }
}
fn write_expr(out: &mut String, expr: &Expr) {
    use Expr as E;
    let wlbls = |o: &mut String, ls: &[String]| write_list(o, ls, |o, l| write_label_name(o, l));
    let is_bu = |e: &Expr| matches!(e, E::Binary { .. } | E::Unary { .. });
    match expr {
        E::NumberLiteral(v, _) if *v == f64::INFINITY => out.push_str("Inf"),
        E::NumberLiteral(v, _) => out.push_str(&format_float_go(*v)),
        E::StringLiteral(_, raw, _) => out.push_str(&go_quote_bytes(raw)),
        E::Paren(i, _) => write_wrapped(out, i, true),
        E::Unary { op, expr, .. } => {
            out.push(if *op == UnaryOp::Add { '+' } else { '-' });
            write_wrapped(out, expr, is_bu(expr));
        }
        E::VectorSelector(vs) => write_vs(out, vs, None),
        E::MatrixSelector(ms) => {
            write_vs(out, &ms.vector, Some((ms.range_ms, ms.range_expr.as_ref())))
        }
        E::Subquery(sq) => {
            write_wrapped(out, &sq.expr, is_bu(&sq.expr));
            out.push('[');
            write_dur_expr(out, sq.range_ms, sq.range_expr.as_ref());
            out.push(':');
            if sq.step_ms > 0 || sq.step_expr.is_some() {
                write_dur_expr(out, sq.step_ms, sq.step_expr.as_ref());
            }
            out.push(']');
            let (at, oe) = ((sq.timestamp_ms, sq.start_or_end), sq.offset_expr.as_ref());
            write_at_offset(out, at, sq.offset_ms, oe);
        }
        E::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            let ni = |e: &E| {
                matches!(e, E::Unary { .. })
                    || matches!(e, E::NumberLiteral(v, _) if v.is_sign_negative() || *v == f64::INFINITY)
            };
            let pow_l = *op == BinOp::Pow && ni(lhs);
            write_wrapped(out, lhs, matches!(lhs.as_ref(), E::Binary { .. }) || pow_l);
            let _ = write!(out, " {}", op.as_str());
            if *return_bool {
                out.push_str(" bool");
            }
            if let Some(m) = matching {
                let grp = matches!(m.card, MC::ManyToOne | MC::OneToMany);
                if m.on || !m.matching_labels.is_empty() || grp {
                    out.push_str(if m.on { " on" } else { " ignoring" });
                    wlbls(out, &m.matching_labels);
                }
                if grp {
                    let l = m.card == MC::ManyToOne;
                    out.push_str(if l { " group_left" } else { " group_right" });
                    if !m.include.is_empty() {
                        wlbls(out, &m.include);
                    }
                }
            }
            out.push(' ');
            write_wrapped(out, rhs, matches!(rhs.as_ref(), E::Binary { .. }));
        }
        E::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            ..
        } => {
            out.push_str(op.as_str());
            if *without || !grouping.is_empty() {
                out.push_str(if *without { " without" } else { " by" });
                wlbls(out, grouping);
            }
            out.push('(');
            if let Some(p) = param {
                write_expr(out, p);
                out.push_str(", ");
            }
            write_expr(out, expr);
            out.push(')');
        }
        E::Call { func, args, .. } => {
            out.push_str(func);
            write_list(out, args, write_expr);
        }
    }
}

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

//! Raw Delta intervals are durable. Rebuilding a prefix in timestamp order
//! makes retries and gap repair independent of arrival order and restarts.
use crate::{
    kernel::STALE_BITS,
    model::{DELTA, DETAIL_HEADER, Point},
    wire::{Count, Histogram, Span, ZeroCount},
};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::BTreeMap;

/// Reduce an expired run to a single seed for the next raw interval.
/// The last point keeps the original start and is never served as a sample.
pub fn fold_prefix(expired: &mut [Point]) -> Result<()> {
    accumulate(expired)?;
    expired.last_mut().context("empty Delta prefix")?.detail[0] |= DELTA;
    Ok(())
}

pub fn accumulate(rows: &mut [Point]) -> Result<()> {
    let mut end = None;
    let mut begin = 0;
    let mut sum = 0.;
    let mut previous: Option<Histogram> = None;
    for point in rows {
        let p = point.as_ref();
        ensure!(p.is_delta(), "inconsistent temporality");
        let reset = end != Some(p.start_ns() as i128);
        if reset {
            begin = p.start_ns();
            sum = 0.;
            previous = None;
        }
        let end_ns = p.end_ns();
        if p.bits == STALE_BITS {
            end = None;
            previous = None;
            sum = 0.;
            point.detail[0] &= !DELTA;
            continue;
        }
        if let Some(data) = p.histogram() {
            let mut hist = Histogram::decode(data)?;
            if let Some(old) = &previous {
                if compatible(old, &hist) {
                    add(&mut hist, old)?;
                } else {
                    begin = p.start_ns();
                    hist.reset_hint = 1;
                }
            }
            let mut buf = point.detail[..DETAIL_HEADER].to_vec();
            hist.encode(&mut buf)?;
            point.detail = buf.into_boxed_slice();
            point.bits = hist.sum.to_bits();
            previous = Some(hist);
        } else {
            sum += f64::from_bits(point.bits);
            point.bits = sum.to_bits();
        }
        point.detail[0] &= !DELTA;
        point.detail[1..9].copy_from_slice(&begin.to_le_bytes());
        end = Some(end_ns);
    }
    Ok(())
}

pub fn compatible(a: &Histogram, b: &Histogram) -> bool {
    a.schema == b.schema
        && a.zero_threshold == b.zero_threshold
        && a.custom_values == b.custom_values
}

pub fn buckets(spans: &[Span], deltas: &[i64]) -> Result<BTreeMap<i32, i64>> {
    let (mut idx, mut count) = (0i32, 0i64);
    let mut result = BTreeMap::new();
    let mut it = deltas.iter();
    for (i, span) in spans.iter().enumerate() {
        ensure!(i == 0 || span.offset >= 0, "overlapping bucket spans");
        idx = idx
            .checked_add(span.offset)
            .context("bucket index overflow")?;
        for _ in 0..span.length {
            count = count
                .checked_add(*it.next().context("missing histogram bucket")?)
                .context("bucket overflow")?;
            ensure!(count >= 0, "negative bucket count");
            if count > 0 {
                result.insert(idx, count);
            }
            idx = idx.checked_add(1).context("bucket index overflow")?;
        }
    }
    ensure!(it.next().is_none(), "extra histogram buckets");
    Ok(result)
}

pub fn pack(values: BTreeMap<i32, i64>) -> Result<(Vec<Span>, Vec<i64>)> {
    let mut spans: Vec<Span> = vec![];
    let mut deltas = Vec::with_capacity(values.len());
    let (mut next, mut last) = (0i32, 0i64);
    for (idx, count) in values {
        ensure!(count >= 0, "negative bucket count");
        if count == 0 {
            continue;
        }
        if !spans.is_empty() && idx == next {
            spans.last_mut().unwrap().length += 1;
        } else {
            spans.push(Span {
                offset: idx.checked_sub(next).context("bucket gap overflow")?,
                length: 1,
            });
        }
        next = idx.checked_add(1).context("bucket index overflow")?;
        deltas.push(count - last);
        last = count;
    }
    Ok((spans, deltas))
}

fn add_side(
    spans: &mut Vec<Span>,
    deltas: &mut Vec<i64>,
    other_spans: &[Span],
    other: &[i64],
) -> Result<()> {
    if spans == other_spans && deltas.len() == other.len() {
        ensure!(crate::kernel::add_deltas(deltas, other), "bucket overflow");
    } else {
        let mut map = buckets(spans, deltas)?;
        for (idx, b) in buckets(other_spans, other)? {
            let v = map.entry(idx).or_default();
            *v = v.checked_add(b).context("bucket overflow")?;
        }
        (*spans, *deltas) = pack(map)?;
    }
    Ok(())
}

pub fn integer_count(h: &Histogram) -> Result<u64> {
    match h.count {
        Some(Count::Int(n)) => Ok(n),
        None => Ok(0),
        _ => bail!("expected integer histogram"),
    }
}
pub fn integer_zero(h: &Histogram) -> Result<u64> {
    match h.zero_count {
        Some(ZeroCount::Int(n)) => Ok(n),
        None => Ok(0),
        _ => bail!("expected integer histogram"),
    }
}
pub fn add(a: &mut Histogram, b: &Histogram) -> Result<()> {
    ensure!(compatible(a, b), "incompatible histogram layouts");
    a.count = Some(Count::Int(
        integer_count(a)?
            .checked_add(integer_count(b)?)
            .context("histogram count overflow")?,
    ));
    a.zero_count = Some(ZeroCount::Int(
        integer_zero(a)?
            .checked_add(integer_zero(b)?)
            .context("zero count overflow")?,
    ));
    add_side(
        &mut a.positive_spans,
        &mut a.positive_deltas,
        &b.positive_spans,
        &b.positive_deltas,
    )?;
    add_side(
        &mut a.negative_spans,
        &mut a.negative_deltas,
        &b.negative_spans,
        &b.negative_deltas,
    )?;
    a.sum += b.sum;
    Ok(())
}

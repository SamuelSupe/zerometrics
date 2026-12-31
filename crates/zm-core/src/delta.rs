//! Raw Delta intervals are durable. Rebuilding a prefix in timestamp order
//! makes retries and gap repair independent of arrival order and restarts.
use crate::{
    kernel::STALE_BITS,
    model::{DELTA, DETAIL_HEADER, Point, check_detail},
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
        check_detail(&point.detail)?;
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
    let (mut idx, mut count) = (0i64, 0i64);
    let mut result = BTreeMap::new();
    let mut it = deltas.iter();
    for (i, span) in spans.iter().enumerate() {
        ensure!(i == 0 || span.offset >= 0, "overlapping bucket spans");
        idx = idx
            .checked_add(i64::from(span.offset))
            .context("bucket index overflow")?;
        for _ in 0..span.length {
            let bucket_idx = i32::try_from(idx).context("bucket index overflow")?;
            count = count
                .checked_add(*it.next().context("missing histogram bucket")?)
                .context("bucket overflow")?;
            ensure!(count >= 0, "negative bucket count");
            if count > 0 {
                result.insert(bucket_idx, count);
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
    let (mut next, mut last) = (0i64, 0i64);
    for (idx, count) in values {
        ensure!(count >= 0, "negative bucket count");
        if count == 0 {
            continue;
        }
        let idx64 = i64::from(idx);
        if !spans.is_empty() && idx64 == next {
            let len = &mut spans.last_mut().unwrap().length;
            *len = len.checked_add(1).context("bucket span length overflow")?;
        } else {
            let gap = idx64.checked_sub(next).context("bucket gap overflow")?;
            let offset = i32::try_from(gap).context("bucket gap overflow")?;
            spans.push(Span { offset, length: 1 });
        }
        next = idx64 + 1;
        deltas.push(count - last);
        last = count;
    }
    Ok((spans, deltas))
}

fn validate_spans_and_counts(spans: &[Span], deltas: &[i64]) -> Result<()> {
    let mut idx = 0i64;
    let mut total = 0usize;
    for (i, span) in spans.iter().enumerate() {
        ensure!(i == 0 || span.offset >= 0, "overlapping bucket spans");
        idx = idx
            .checked_add(i64::from(span.offset))
            .context("bucket index overflow")?;
        let len = span.length as usize;
        if len > 0 {
            let last = idx
                .checked_add(len as i64 - 1)
                .context("bucket index overflow")?;
            let _ = i32::try_from(idx).context("bucket index overflow")?;
            let _ = i32::try_from(last).context("bucket index overflow")?;
            idx = last + 1;
        }
        total = total
            .checked_add(len)
            .context("bucket span length overflow")?;
    }
    ensure!(
        total == deltas.len(),
        "histogram span/bucket length mismatch"
    );
    let mut acc = 0i64;
    for &d in deltas {
        acc = acc.checked_add(d).context("bucket overflow")?;
        ensure!(acc >= 0, "negative bucket count");
    }
    Ok(())
}

fn add_side(
    spans: &mut Vec<Span>,
    deltas: &mut Vec<i64>,
    other_spans: &[Span],
    other: &[i64],
) -> Result<()> {
    if spans == other_spans && deltas.len() == other.len() {
        ensure!(crate::kernel::add_deltas(deltas, other), "bucket overflow");
        validate_spans_and_counts(spans, deltas)?;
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
    ensure!(
        a.positive_counts.is_empty()
            && a.negative_counts.is_empty()
            && b.positive_counts.is_empty()
            && b.negative_counts.is_empty(),
        "expected integer histogram"
    );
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::HISTOGRAM;

    #[test]
    fn aligned_histogram_add_catches_prefix_sum_overflow() {
        // Individual deltas [4e18, 2e18] + [4e18, 2e18] = [8e18, 4e18] do not overflow i64,
        // but the cumulative count of bucket 1 is 12e18 > i64::MAX!
        let make = || Histogram {
            count: Some(Count::Int(10_000_000_000_000_000_000)),
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![4_000_000_000_000_000_000, 2_000_000_000_000_000_000],
            ..Default::default()
        };
        let mut a = make();
        let b = make();
        assert!(add(&mut a, &b).is_err());
    }

    #[test]
    fn add_rejects_float_bucket_counts() {
        let mut a = Histogram {
            positive_counts: vec![1.0],
            ..Default::default()
        };
        let b = Histogram::default();
        assert!(add(&mut a, &b).is_err());
    }

    #[test]
    fn buckets_and_pack_handle_i32_max_index() {
        let mut m = BTreeMap::new();
        m.insert(i32::MAX, 5);
        let (spans, deltas) = pack(m.clone()).unwrap();
        assert_eq!(buckets(&spans, &deltas).unwrap(), m);
    }

    #[test]
    fn accumulate_rejects_corrupt_short_detail_without_panicking() {
        let mut pts = vec![Point {
            ts: 1000,
            bits: 1.0f64.to_bits(),
            detail: vec![DELTA | HISTOGRAM].into_boxed_slice(),
        }];
        assert!(accumulate(&mut pts).is_err());
    }
}

//! Durable Delta intervals rebuilt in timestamp order for order-independent retries and gap repair.
use crate::{
    kernel::STALE_BITS,
    model::{DELTA, DETAIL_HEADER, MAX_PAYLOAD, Point, check_detail},
    wire::{Count, Histogram, Span, ZeroCount},
};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;
use std::collections::BTreeMap;

pub fn fold_prefix(expired: &mut [Point]) -> Result<()> {
    accumulate(expired)?;
    expired.last_mut().context("empty Delta prefix")?.detail[0] |= DELTA;
    Ok(())
}
pub fn accumulate(rows: &mut [Point]) -> Result<()> {
    let (mut end, mut begin, mut sum, mut previous) = (None, 0, 0., None::<Histogram>);
    for point in rows {
        check_detail(&point.detail)?;
        let p = point.as_ref();
        ensure!(p.is_delta(), "inconsistent temporality");
        if end != Some(p.start_ns() as i128) {
            (begin, sum, previous) = (p.start_ns(), 0., None);
        }
        let end_ns = p.end_ns();
        if p.bits == STALE_BITS {
            (end, previous, sum) = (None, None, 0.);
            point.detail[0] &= !DELTA;
            continue;
        }
        if let Some(data) = p.histogram() {
            let mut hist = Histogram::decode(data)?;
            if let Some(old) = &previous {
                if compatible(old, &hist) {
                    add(&mut hist, old)?;
                } else {
                    (begin, hist.reset_hint) = (p.start_ns(), 1);
                }
            }
            let mut buf = point.detail[..DETAIL_HEADER].to_vec();
            hist.encode(&mut buf)?;
            ensure!(buf.len() <= MAX_PAYLOAD, "bad sample payload");
            (point.detail, point.bits, previous) =
                (buf.into_boxed_slice(), hist.sum.to_bits(), Some(hist));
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
fn walk_spans(spans: &[Span], mut on: impl FnMut(i64, usize) -> Result<()>) -> Result<usize> {
    let (mut idx, mut total) = (0i64, 0usize);
    for (i, s) in spans.iter().enumerate() {
        ensure!(i == 0 || s.offset >= 0, "overlapping bucket spans");
        idx = idx
            .checked_add(i64::from(s.offset))
            .context("bucket index overflow")?;
        let len = s.length as usize;
        if len > 0 {
            let last = idx
                .checked_add(len as i64 - 1)
                .context("bucket index overflow")?;
            let _ = (i32::try_from(idx)?, i32::try_from(last)?);
            on(idx, len)?;
            idx = last + 1;
        }
        total = total
            .checked_add(len)
            .context("bucket span length overflow")?;
    }
    Ok(total)
}
pub fn buckets(spans: &[Span], deltas: &[i64]) -> Result<BTreeMap<i32, i64>> {
    let (mut count, mut out, mut it) = (0i64, BTreeMap::new(), deltas.iter());
    walk_spans(spans, |start, len| {
        for off in 0..len {
            let d = *it.next().context("missing bucket")?;
            count = count.checked_add(d).context("overflow")?;
            ensure!(count >= 0, "negative bucket count");
            if count > 0 {
                out.insert((start + off as i64) as i32, count);
            }
        }
        Ok(())
    })?;
    ensure!(it.next().is_none(), "extra histogram buckets");
    Ok(out)
}
pub fn pack(values: BTreeMap<i32, i64>) -> Result<(Vec<Span>, Vec<i64>)> {
    let (mut spans, mut deltas) = (Vec::<Span>::new(), Vec::with_capacity(values.len()));
    let (mut next, mut last) = (0i64, 0i64);
    for (idx, count) in values {
        ensure!(count >= 0, "negative bucket count");
        if count == 0 {
            continue;
        }
        let idx64 = i64::from(idx);
        if !spans.is_empty() && idx64 == next {
            let l = &mut spans.last_mut().unwrap().length;
            *l = l.checked_add(1).context("span len overflow")?;
        } else {
            let mut gap = idx64.checked_sub(next).context("gap overflow")?;
            while gap > i64::from(i32::MAX) {
                spans.push(Span {
                    offset: i32::MAX,
                    length: 0,
                });
                gap -= i64::from(i32::MAX);
            }
            let offset = i32::try_from(gap).context("gap")?;
            spans.push(Span { offset, length: 1 });
        }
        deltas.push(count - last);
        (next, last) = (idx64 + 1, count);
    }
    Ok((spans, deltas))
}
type Side = Option<(Vec<Span>, Vec<i64>)>;
fn prep_side(sa: &[Span], da: &[i64], sb: &[Span], db: &[i64]) -> Result<Side> {
    if sa == sb && da.len() == db.len() {
        ensure!(
            walk_spans(sa, |_, _| Ok(()))? == da.len(),
            "span/bucket mismatch"
        );
        let (mut aa, mut ab) = (0i64, 0i64);
        for (&x, &y) in da.iter().zip(db) {
            aa = aa.checked_add(x).context("ovf")?;
            ab = ab.checked_add(y).context("ovf")?;
            ensure!(aa >= 0 && ab >= 0, "negative bucket count");
            let _ = (
                aa.checked_add(ab).context("ovf")?,
                x.checked_add(y).context("ovf")?,
            );
        }
        return Ok(None);
    }
    let mut map = buckets(sa, da)?;
    for (idx, v) in buckets(sb, db)? {
        let e = map.entry(idx).or_default();
        *e = e.checked_add(v).context("bucket overflow")?;
    }
    Ok(Some(pack(map)?))
}
fn apply_side(sa: &mut Vec<Span>, da: &mut Vec<i64>, db: &[i64], m: Side) -> Result<()> {
    if let Some((s, d)) = m {
        (*sa, *da) = (s, d);
    } else {
        ensure!(crate::kernel::add_deltas(da, db), "overflow");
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
    let no_f = [
        &a.positive_counts,
        &a.negative_counts,
        &b.positive_counts,
        &b.negative_counts,
    ]
    .iter()
    .all(|v| v.is_empty());
    ensure!(compatible(a, b) && no_f, "incompatible or float histogram");
    let count = integer_count(a)?
        .checked_add(integer_count(b)?)
        .context("count overflow")?;
    let zero = integer_zero(a)?
        .checked_add(integer_zero(b)?)
        .context("zero overflow")?;
    let pos = prep_side(
        &a.positive_spans,
        &a.positive_deltas,
        &b.positive_spans,
        &b.positive_deltas,
    )?;
    let neg = prep_side(
        &a.negative_spans,
        &a.negative_deltas,
        &b.negative_spans,
        &b.negative_deltas,
    )?;
    apply_side(
        &mut a.positive_spans,
        &mut a.positive_deltas,
        &b.positive_deltas,
        pos,
    )?;
    apply_side(
        &mut a.negative_spans,
        &mut a.negative_deltas,
        &b.negative_deltas,
        neg,
    )?;
    (a.count, a.zero_count) = (Some(Count::Int(count)), Some(ZeroCount::Int(zero)));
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

    #[test]
    fn prop_aligned_add_rejects_negative_and_never_mutates_on_error() {
        use crate::prop;
        prop::check(
            "delta_add_aligned_sound_and_atomic",
            300,
            |r| {
                let n = 1 + r.next_usize(12);
                let a: Vec<i64> = (0..n)
                    .map(|_| {
                        if r.next_usize(4) == 0 {
                            r.range_i64(-10, 10)
                        } else {
                            r.edge_i64()
                        }
                    })
                    .collect();
                let b: Vec<i64> = (0..n)
                    .map(|_| {
                        if r.next_usize(4) == 0 {
                            r.range_i64(-10, 20)
                        } else {
                            r.edge_i64()
                        }
                    })
                    .collect();
                (a, b)
            },
            |(a, b)| {
                let mut out = Vec::new();
                if a.len() > 1 {
                    out.push((a[..a.len() - 1].to_vec(), b[..b.len() - 1].to_vec()));
                    out.push((a[1..].to_vec(), b[1..].to_vec()));
                }
                for (i, &v) in a.iter().enumerate() {
                    for sv in prop::shrink_i64(v).into_iter().take(2) {
                        let mut na = a.clone();
                        na[i] = sv;
                        out.push((na, b.clone()));
                    }
                }
                out
            },
            |(da, db)| {
                let spans = vec![Span {
                    offset: 0,
                    length: da.len() as u32,
                }];
                let mut ha = Histogram {
                    positive_spans: spans.clone(),
                    positive_deltas: da.clone(),
                    ..Default::default()
                };
                let orig = ha.clone();
                let hb = Histogram {
                    positive_spans: spans.clone(),
                    positive_deltas: db.clone(),
                    ..Default::default()
                };
                // Reference via slow map path (validated buckets on both inputs)
                let ref_res: Result<BTreeMap<i32, i64>> = (|| {
                    let mut m = buckets(&spans, da)?;
                    for (idx, v) in buckets(&spans, db)? {
                        let e = m.entry(idx).or_default();
                        *e = e.checked_add(v).context("overflow")?;
                    }
                    Ok(m)
                })();
                let got = add(&mut ha, &hb);
                match (got, ref_res) {
                    (Ok(()), Ok(want)) => {
                        let got_map = buckets(&ha.positive_spans, &ha.positive_deltas).unwrap();
                        if got_map != want {
                            return Err(format!("map mismatch: got {got_map:?}, want {want:?}"));
                        }
                    }
                    (Err(_), Err(_)) => {
                        if ha != orig {
                            return Err("a mutated on error!".to_owned());
                        }
                    }
                    (Ok(()), Err(e)) => {
                        return Err(format!("fast path accepted invalid input: {e}"));
                    }
                    (Err(e), Ok(_)) => {
                        // Overflow of intermediate delta difference when counts themselves fit?
                        // Both inputs valid so delta sum only overflows if counts differ by > i64::MAX
                        // which is impossible since all counts are in 0..=i64::MAX (diff in -i64::MAX..=i64::MAX).
                        return Err(format!("fast path rejected valid input: {e}"));
                    }
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_pack_buckets_roundtrip_including_wide_i32_gaps() {
        use crate::prop;
        prop::check(
            "delta_pack_buckets_i32_gaps",
            256,
            |r| {
                r.vec(16, |r| {
                    let idx = match r.next_usize(5) {
                        0 => i32::MIN,
                        1 => i32::MAX,
                        2 => r.range_i64(-1_800_000_000, -1_200_000_000) as i32,
                        3 => r.range_i64(1_200_000_000, 1_800_000_000) as i32,
                        _ => r.range_i64(-64, 64) as i32,
                    };
                    let cnt = r.range_i64(0, 10_000);
                    (idx, cnt)
                })
            },
            |v| prop::shrink_vec(v, |_| vec![]),
            |pairs| {
                let mut m = BTreeMap::new();
                for &(k, v) in pairs {
                    if v > 0 {
                        m.insert(k, v);
                    }
                }
                let (spans, deltas) = pack(m.clone()).map_err(|e| e.to_string())?;
                let back = buckets(&spans, &deltas).map_err(|e| e.to_string())?;
                if back != m {
                    return Err(format!("roundtrip mismatch: got {back:?}, want {m:?}"));
                }
                Ok(())
            },
        );
    }

    #[test]
    fn accumulate_rejects_histogram_exceeding_max_payload() {
        // Two disjoint valid histograms each ~2.1 MiB whose sum exceeds MAX_PAYLOAD (4 MiB).
        let make_hist = |base: i32, count: usize| {
            let mut m = BTreeMap::new();
            for i in 0..count {
                m.insert(base + (i as i32) * 4, 10_000_000_000_000 + i as i64);
            }
            let (positive_spans, positive_deltas) = pack(m).unwrap();
            let h = Histogram {
                count: Some(Count::Int(count as u64)),
                positive_spans,
                positive_deltas,
                ..Default::default()
            };
            let mut d = vec![DELTA | HISTOGRAM];
            d.extend_from_slice(&0u64.to_le_bytes());
            d.extend_from_slice(&0u32.to_le_bytes());
            h.encode(&mut d).unwrap();
            d
        };
        let d0 = make_hist(0, 320_000);
        let d1_raw = make_hist(2, 320_000);
        assert!(d0.len() <= MAX_PAYLOAD && d1_raw.len() <= MAX_PAYLOAD);
        assert!(d0.len() + d1_raw.len() > MAX_PAYLOAD);
        let mut d1 = d1_raw;
        // Chain start_ns of p1 to end_ns of p0 (1000ms = 1_000_000_000ns)
        d1[1..9].copy_from_slice(&1_000_000_000u64.to_le_bytes());
        let mut pts = vec![
            Point {
                ts: 1000,
                bits: 0,
                detail: d0.into_boxed_slice(),
            },
            Point {
                ts: 2000,
                bits: 0,
                detail: d1.into_boxed_slice(),
            },
        ];
        assert!(accumulate(&mut pts).is_err());
    }
}

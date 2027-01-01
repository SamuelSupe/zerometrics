//! Sparse integer/float histogram bucket algebra, schema downscaling, and zero-threshold widening.
use super::def_structs;
use crate::kernel::{Bucket, bucket_bits_advance};
use crate::model::{DETAIL_HEADER, HISTOGRAM, Point};
use crate::wire::{Count, Histogram, Span, ZeroCount};
use anyhow::{Context, Result, ensure};
use prost::Message;

type Side = Vec<Bucket>;
fn bkt(index: i64, count: f64) -> Bucket {
    Bucket { index, count }
}
fn span(offset: i32, length: u32) -> Span {
    Span { offset, length }
}

fn exp_bound(idx: i64, s: i32) -> f64 {
    let n = 1i64 << s.unsigned_abs();
    let (e, b) = if s <= 0 {
        (idx.saturating_mul(n), 1.)
    } else {
        (
            idx.div_euclid(n),
            2f64.powf(idx.rem_euclid(n) as f64 / n as f64),
        )
    };
    match e {
        1024.. => f64::INFINITY,
        ..=-1075 => 0.,
        e => b * 2f64.powi((e / 2) as i32) * 2f64.powi(e as i32 - (e / 2) as i32),
    }
}

fn unpack(spans: &[Span], deltas: &[i64], counts: &[f64]) -> Result<Side> {
    let mut out = Side::with_capacity(deltas.len().max(counts.len()));
    let (mut pos, mut lvl, mut i) = (0i64, 0i64, 0);
    for (j, s) in spans.iter().enumerate() {
        ensure!(j == 0 || s.offset >= 0, "overlapping histogram spans");
        pos = pos
            .checked_add(i64::from(s.offset))
            .context("bucket index overflow")?;
        for _ in 0..s.length {
            let v = if counts.is_empty() {
                let d = *deltas.get(i).context("missing histogram bucket")?;
                lvl = lvl.checked_add(d).context("histogram overflow")?;
                lvl as f64
            } else {
                *counts.get(i).context("missing histogram bucket")?
            };
            ensure!(v >= 0., "invalid histogram bucket count");
            if v != 0. {
                out.push(bkt(i32::try_from(pos)? as i64, v));
            }
            (i, pos) = (i + 1, pos + 1);
        }
    }
    Ok(out)
}

fn pack(side: &Side) -> Result<(Vec<Span>, Vec<f64>)> {
    let (mut spans, mut counts, mut next) =
        (Vec::<Span>::new(), Vec::with_capacity(side.len()), 0i64);
    for &Bucket { index: i, count } in side.iter().filter(|b| b.count != 0.) {
        if let Some(l) = spans.last_mut()
            && i == next
            && l.length < u32::MAX
        {
            l.length += 1;
        } else {
            let mut gap = i.checked_sub(next).context("bucket gap overflow")?;
            let lim = i64::from(i32::MAX);
            while gap > lim {
                spans.push(span(i32::MAX, 0));
                gap -= lim;
            }
            spans.push(span(i32::try_from(gap)?, 1));
        }
        counts.push(count);
        next = i + 1;
    }
    Ok((spans, counts))
}

fn lower(old: &Side, new: &Side) -> bool {
    if bucket_bits_advance(old, new) {
        return false;
    }
    let mut n = 0;
    old.iter().any(|a| {
        while n < new.len() && new[n].index < a.index {
            n += 1;
        }
        new.get(n)
            .filter(|b| b.index == a.index)
            .map_or(0., |b| b.count)
            < a.count
    })
}

fn add_side(to: &mut Side, from: &Side, f: f64) {
    if from.is_empty() {
        return;
    }
    if to.len() == from.len() && to.iter().zip(from).all(|(a, b)| a.index == b.index) {
        for (a, b) in to.iter_mut().zip(from) {
            a.count += f * b.count;
        }
        return;
    }
    let mut m = Vec::with_capacity(to.len().max(from.len()));
    let mut old = to.iter().copied().peekable();
    for &b in from {
        while old.peek().is_some_and(|a| a.index < b.index) {
            m.push(old.next().unwrap());
        }
        let base = old.next_if(|a| a.index == b.index).map_or(0., |a| a.count);
        m.push(bkt(b.index, base + f * b.count));
    }
    m.extend(old);
    *to = m;
}

def_structs! {
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    pub(super) struct Distribution {
        schema: i32, threshold: f64, bounds: Vec<f64>, pub count: f64, pub sum: f64,
        zero: f64, positive: Side, negative: Side, pub hint: i32,
    }
}

impl Distribution {
    pub fn decode(data: &[u8]) -> Result<Self> {
        let h = Histogram::decode(data)?;
        let count = h.count.map_or(0., |c| match c {
            Count::Int(v) => v as f64,
            Count::Float(v) => v,
        });
        let zero = h.zero_count.map_or(0., |c| match c {
            ZeroCount::Int(v) => v as f64,
            ZeroCount::Float(v) => v,
        });
        Ok(Self {
            schema: h.schema,
            threshold: h.zero_threshold,
            bounds: h.custom_values,
            count,
            sum: h.sum,
            zero,
            positive: unpack(&h.positive_spans, &h.positive_deltas, &h.positive_counts)?,
            negative: unpack(&h.negative_spans, &h.negative_deltas, &h.negative_counts)?,
            hint: h.reset_hint,
        })
    }
    fn is_exp(&self) -> bool {
        (-4..=8).contains(&self.schema) && self.bounds.is_empty()
    }
    fn compat(&self, o: &Self) -> bool {
        self.schema == o.schema && self.threshold == o.threshold && self.bounds == o.bounds
    }
    fn align_to(&mut self, schema: i32, zt: f64) -> bool {
        if schema < self.schema {
            let sh = (self.schema - schema) as u32;
            for side in [&mut self.positive, &mut self.negative] {
                let mut m = Side::with_capacity(side.len());
                for b in side.iter().copied().filter(|b| b.count != 0.) {
                    let index = ((b.index - 1) >> sh) + 1;
                    match m.last_mut() {
                        Some(l) if l.index == index => l.count += b.count,
                        _ => m.push(bkt(index, b.count)),
                    }
                }
                *side = m;
            }
            self.schema = schema;
        }
        let mut split = false;
        if zt > self.threshold {
            let (s, old) = (self.schema, self.threshold);
            for side in [&mut self.positive, &mut self.negative] {
                side.retain(|b| {
                    let (hi, lo) = (exp_bound(b.index, s), exp_bound(b.index - 1, s).max(old));
                    split |= b.count != 0. && lo < zt && zt < hi;
                    let drop = hi <= zt;
                    if drop {
                        self.zero += b.count;
                    }
                    !drop
                });
            }
            self.threshold = zt;
        }
        split
    }
    pub fn has_reset(&self, prev: &Self) -> bool {
        if self.hint == 1 || self.count < prev.count {
            return true;
        }
        let mut tmp;
        let p = if self.compat(prev) {
            prev
        } else if self.is_exp()
            && prev.is_exp()
            && self.schema <= prev.schema
            && self.threshold >= prev.threshold
        {
            tmp = prev.clone();
            if tmp.align_to(self.schema, self.threshold) {
                return true;
            }
            &tmp
        } else {
            return true;
        };
        self.zero < p.zero
            || lower(&p.positive, &self.positive)
            || lower(&p.negative, &self.negative)
    }
    pub fn combine(&mut self, o: &Self, f: f64) -> Result<()> {
        let mut tmp;
        let rhs = if self.compat(o) {
            o
        } else {
            ensure!(
                self.is_exp() && o.is_exp(),
                "incompatible histogram schemas"
            );
            let (s, z) = (self.schema.min(o.schema), self.threshold.max(o.threshold));
            self.align_to(s, z);
            if o.schema == s && o.threshold == z {
                o
            } else {
                tmp = o.clone();
                tmp.align_to(s, z);
                &tmp
            }
        };
        self.count += f * rhs.count;
        self.sum += f * rhs.sum;
        self.zero += f * rhs.zero;
        add_side(&mut self.positive, &rhs.positive, f);
        add_side(&mut self.negative, &rhs.negative, f);
        Ok(())
    }
    pub fn clear(&mut self) {
        (self.count, self.sum, self.zero) = (0., 0., 0.);
        self.positive.clear();
        self.negative.clear();
    }
    pub fn point(&self, ts: i64) -> Result<Point> {
        let ((ps, pc), (ns, nc)) = (pack(&self.positive)?, pack(&self.negative)?);
        let h = Histogram {
            schema: self.schema,
            zero_threshold: self.threshold,
            sum: self.sum,
            reset_hint: 3,
            custom_values: self.bounds.clone(),
            count: Some(Count::Float(self.count)),
            zero_count: Some(ZeroCount::Float(self.zero)),
            positive_spans: ps,
            positive_counts: pc,
            negative_spans: ns,
            negative_counts: nc,
            ..Default::default()
        };
        let mut detail = vec![0; DETAIL_HEADER];
        detail[0] = HISTOGRAM;
        h.encode(&mut detail)?;
        Ok(Point {
            ts,
            bits: self.sum.to_bits(),
            detail: detail.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn sparse_bucket_resets_and_window_merges_preserve_indices_and_counts() {
        let make = |i: i64| Bucket {
            index: i - 264,
            count: (i + 1) as f64,
        };
        let before: Vec<_> = (0..521).map(make).collect();
        let mut after: Vec<_> = before
            .iter()
            .map(|&v| Bucket {
                count: v.count + 1.,
                ..v
            })
            .collect();
        assert!(!lower(&before, &after));
        for i in [0, 1, 3, 4, 15, 16, 255, 256, 257, 511, 512, 520] {
            after[i].count -= 1.5;
            assert!(lower(&before, &after), "decrease at {i}");
            after[i].count += 1.5;
            let old = after.remove(i);
            assert!(lower(&before, &after), "missing at {i}");
            after.insert(i, old);
        }
        for step in [1, 2, 3, 16, 47] {
            let subset: Vec<_> = before.iter().copied().step_by(step).collect();
            assert!(!lower(&subset, &after));
            for factor in [-1., 1.] {
                let mut expected: BTreeMap<_, _> =
                    subset.iter().map(|b| (b.index, b.count)).collect();
                let mut v = subset.clone();
                let other: Vec<_> = after.iter().copied().skip(4).step_by(5).collect();
                for b in &other {
                    *expected.entry(b.index).or_default() += b.count * factor;
                }
                add_side(&mut v, &other, factor);
                assert_eq!(
                    v,
                    expected
                        .into_iter()
                        .map(|(index, count)| Bucket { index, count })
                        .collect::<Vec<_>>()
                );
                if factor == 1. {
                    let (spans, counts) = pack(&v).unwrap();
                    assert_eq!(unpack(&spans, &[], &counts).unwrap(), v);
                }
            }
        }
    }

    #[test]
    fn prop_bug17_wide_bucket_gap_pack_roundtrip() {
        use zm_core::prop::{check, shrink_i64, shrink_vec};
        check(
            "bug17_wide_bucket_gap_pack",
            128,
            |r| {
                let mut xs = vec![
                    (
                        r.range_i64(i32::MIN as i64, -1_100_000_000),
                        r.range_u64(1, 50),
                    ),
                    (
                        r.range_i64(1_100_000_000, i32::MAX as i64),
                        r.range_u64(1, 50),
                    ),
                ];
                for _ in 0..r.next_usize(6) {
                    xs.push((
                        r.range_i64(i32::MIN as i64, i32::MAX as i64),
                        r.range_u64(1, 50),
                    ));
                }
                xs.sort_unstable_by_key(|&(i, _)| i);
                xs.dedup_by_key(|x| x.0);
                xs
            },
            |xs| {
                shrink_vec(xs, |&(i, c)| {
                    shrink_i64(i)
                        .into_iter()
                        .map(|ni| (ni.clamp(i32::MIN as i64, i32::MAX as i64), c))
                        .collect()
                })
                .into_iter()
                .map(|mut v| {
                    v.sort_unstable_by_key(|&(i, _)| i);
                    v.dedup_by_key(|x| x.0);
                    v
                })
                .collect()
            },
            |xs| -> Result<()> {
                let side: Side = xs
                    .iter()
                    .map(|&(index, c)| Bucket {
                        index,
                        count: c as f64,
                    })
                    .collect();
                let (spans, counts) = pack(&side)?;
                ensure!(
                    spans.iter().skip(1).all(|s| s.offset >= 0),
                    "negative non-initial span offset"
                );
                ensure!(
                    unpack(&spans, &[], &counts)? == side,
                    "pack/unpack mismatch"
                );
                let d = Distribution {
                    schema: 3,
                    threshold: 0.,
                    bounds: vec![],
                    count: side.iter().map(|b| b.count).sum(),
                    sum: 1.,
                    zero: 0.,
                    positive: side.clone(),
                    negative: side,
                    hint: 2,
                };
                let pt = d.point(1000)?;
                let dec = Distribution::decode(pt.as_ref().histogram().context("hist")?)?;
                ensure!(
                    dec.positive == d.positive && dec.negative == d.negative,
                    "point roundtrip mismatch"
                );
                Ok(())
            },
        );
    }

    #[test]
    fn prop_bug18_histogram_schema_downscale_and_zero_widen() {
        use zm_core::prop::{check, shrink_vec};
        let mk = |schema: i32, zt: f64, zero: f64, pos: Vec<(i64, f64)>| {
            let mut b: BTreeMap<i64, f64> = BTreeMap::new();
            for (i, c) in pos {
                *b.entry(i).or_default() += c;
            }
            let positive: Side = b
                .into_iter()
                .filter(|&(_, c)| c != 0.)
                .map(|(index, count)| Bucket { index, count })
                .collect();
            let count = zero + positive.iter().map(|x| x.count).sum::<f64>();
            Distribution {
                schema,
                threshold: zt,
                bounds: vec![],
                count,
                sum: count * 2.0,
                zero,
                positive,
                negative: vec![],
                hint: 2,
            }
        };
        check(
            "bug18_schema_downscale_zero_widen",
            128,
            |r| {
                let s1 = r.range_i64(1, 8) as i32;
                let s2 = r.range_i64(-2, s1 as i64 - 1) as i32;
                let base_zt = exp_bound(r.range_i64(-4, 0), s2);
                let widen_k = r.range_i64(1, 4);
                let wide_zt = exp_bound(widen_k, s2);
                let init: Vec<(i64, u64)> = (0..r.range_u64(1, 8))
                    .map(|_| (r.range_i64(-8, 16), r.range_u64(1, 20)))
                    .collect();
                let extra: Vec<(i64, u64)> = (0..r.range_u64(1, 8))
                    .map(|_| (r.range_i64(widen_k + 1, widen_k + 8), r.range_u64(1, 20)))
                    .collect();
                (s1, s2, base_zt, wide_zt, init, extra)
            },
            |&(s1, s2, z1, z2, ref init, ref extra)| {
                shrink_vec(init, |_| vec![])
                    .into_iter()
                    .map(|ni| (s1, s2, z1, z2, ni, extra.clone()))
                    .collect()
            },
            |&(s1, s2, z1, z2, ref init, ref extra)| -> Result<()> {
                // Start with fine schema s1 and threshold z1, all buckets > z1.
                let mut prev = mk(
                    s1,
                    z1,
                    2.0,
                    init.iter().map(|&(i, c)| (i, c as f64)).collect(),
                );
                prev.align_to(s1, z1);
                // Produce a valid monotone successor at coarser schema s2 and wider boundary-aligned threshold z2.
                let mut cur = prev.clone();
                cur.align_to(s2, z2);
                let add_dist = mk(
                    s2,
                    z2,
                    3.0,
                    extra.iter().map(|&(i, c)| (i, c as f64)).collect(),
                );
                cur.combine(&add_dist, 1.0)?;
                ensure!(
                    !cur.has_reset(&prev),
                    "monotone downscale+widen falsely treated as reset"
                );
                let mut delta = cur.clone();
                delta.combine(&prev, -1.0)?;
                ensure!(
                    delta.positive.iter().all(|b| b.count >= 0.0),
                    "negative delta bucket"
                );
                let bsum: f64 = delta.positive.iter().map(|b| b.count).sum();
                ensure!(
                    (delta.zero + bsum - delta.count).abs() < 1e-6,
                    "count conservation violated"
                );
                ensure!(
                    (delta.count - add_dist.count).abs() < 1e-6,
                    "delta count mismatch"
                );
                // Now verify splitting a populated bucket DOES trigger has_reset.
                if let Some(b) = prev.positive.first() {
                    let lo = exp_bound(b.index - 1, prev.schema).max(prev.threshold);
                    let hi = exp_bound(b.index, prev.schema);
                    let mid = (lo + hi) * 0.5;
                    if lo < mid && mid < hi {
                        let mut split = prev.clone();
                        split.threshold = mid;
                        ensure!(
                            split.has_reset(&prev),
                            "bucket-splitting threshold must signal reset"
                        );
                    }
                }
                Ok(())
            },
        );
    }
}

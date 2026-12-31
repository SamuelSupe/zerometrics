//! Convert sparse integer deltas and floating counts to the same bucket space.
//! A histogram window stores a distribution, never an average of quantiles.
use crate::{
    kernel::{Bucket, bucket_bits_advance},
    model::{DETAIL_HEADER, HISTOGRAM, Point},
    wire::{Count, Histogram, Span, ZeroCount},
};
use anyhow::{Context, Result, ensure};
use prost::Message;
type Side = Vec<Bucket>;

fn unpack(spans: &[Span], deltas: &[i64], counts: &[f64]) -> Result<Side> {
    let mut out = Side::with_capacity(deltas.len().max(counts.len()));
    let mut pos = 0i64;
    let mut level = 0i64;
    let mut i = 0;
    for (j, span) in spans.iter().enumerate() {
        ensure!(j == 0 || span.offset >= 0, "overlapping histogram spans");
        pos += i64::from(span.offset);
        for _ in 0..span.length {
            let v = if counts.is_empty() {
                level = level
                    .checked_add(*deltas.get(i).context("missing histogram bucket")?)
                    .context("histogram overflow")?;
                level as f64
            } else {
                *counts.get(i).context("missing histogram bucket")?
            };
            ensure!(v >= 0., "invalid histogram bucket count");
            if v != 0. {
                out.push(Bucket {
                    index: i32::try_from(pos)? as i64,
                    count: v,
                });
            }
            i += 1;
            pos += 1;
        }
    }
    Ok(out)
}
fn pack(side: &Side) -> Result<(Vec<Span>, Vec<f64>)> {
    let mut spans: Vec<Span> = vec![];
    let mut counts = Vec::with_capacity(side.len());
    let mut next = 0i64;
    for &Bucket { index: i, count } in side {
        if count == 0. {
            continue;
        }
        if let Some(last) = spans.last_mut()
            && i == next
        {
            last.length += 1;
        } else {
            spans.push(Span {
                offset: i32::try_from(i - next)?,
                length: 1,
            });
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
    // New positive buckets are allowed. A missing old bucket has count zero.
    let mut next = 0;
    for a in old {
        while next < new.len() && new[next].index < a.index {
            next += 1;
        }
        let count = new
            .get(next)
            .filter(|b| b.index == a.index)
            .map_or(0., |b| b.count);
        if count < a.count {
            return true;
        }
    }
    false
}

fn add_side(to: &mut Side, from: &Side, factor: f64) {
    if from.is_empty() {
        return;
    }
    if to.len() == from.len() && to.iter().zip(from).all(|(a, b)| a.index == b.index) {
        for (a, b) in to.iter_mut().zip(from) {
            a.count += factor * b.count;
        }
        return;
    }
    let mut merged = Vec::with_capacity(to.len().max(from.len()));
    let mut old = to.iter().copied().peekable();
    for &b in from {
        while old.peek().is_some_and(|a| a.index < b.index) {
            merged.push(old.next().unwrap());
        }
        let before = old.next_if(|a| a.index == b.index).map_or(0., |a| a.count);
        merged.push(Bucket {
            index: b.index,
            count: before + factor * b.count,
        });
    }
    merged.extend(old);
    *to = merged;
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Distribution {
    schema: i32,
    threshold: f64,
    bounds: Vec<f64>,
    pub count: f64,
    pub sum: f64,
    zero: f64,
    positive: Side,
    negative: Side,
    pub hint: i32,
}
impl Distribution {
    pub fn decode(data: &[u8]) -> Result<Self> {
        let h = Histogram::decode(data)?;
        Ok(Self {
            schema: h.schema,
            threshold: h.zero_threshold,
            bounds: h.custom_values,
            count: match h.count {
                None => 0.,
                Some(Count::Int(v)) => v as f64,
                Some(Count::Float(v)) => v,
            },
            sum: h.sum,
            zero: match h.zero_count {
                None => 0.,
                Some(ZeroCount::Int(v)) => v as f64,
                Some(ZeroCount::Float(v)) => v,
            },
            positive: unpack(&h.positive_spans, &h.positive_deltas, &h.positive_counts)?,
            negative: unpack(&h.negative_spans, &h.negative_deltas, &h.negative_counts)?,
            hint: h.reset_hint,
        })
    }
    fn compatible(&self, other: &Self) -> bool {
        self.schema == other.schema
            && self.threshold == other.threshold
            && self.bounds == other.bounds
    }
    pub fn has_reset(&self, prev: &Self) -> bool {
        self.hint == 1
            || !self.compatible(prev)
            || self.count < prev.count
            || self.zero < prev.zero
            || lower(&prev.positive, &self.positive)
            || lower(&prev.negative, &self.negative)
    }
    pub fn combine(&mut self, other: &Self, factor: f64) -> Result<()> {
        ensure!(
            self.compatible(other),
            "cannot combine different histogram schemas, explicit bounds or zero thresholds"
        );
        self.count += factor * other.count;
        self.sum += factor * other.sum;
        self.zero += factor * other.zero;
        for (to, from) in [
            (&mut self.positive, &other.positive),
            (&mut self.negative, &other.negative),
        ] {
            add_side(to, from, factor);
        }
        Ok(())
    }
    pub fn clear(&mut self) {
        self.count = 0.;
        self.sum = 0.;
        self.zero = 0.;
        self.positive.clear();
        self.negative.clear();
    }
    pub fn point(&self, ts: i64) -> Result<Point> {
        let (positive_spans, positive_counts) = pack(&self.positive)?;
        let (negative_spans, negative_counts) = pack(&self.negative)?;
        let h = Histogram {
            schema: self.schema,
            zero_threshold: self.threshold,
            custom_values: self.bounds.clone(),
            count: Some(Count::Float(self.count)),
            zero_count: Some(ZeroCount::Float(self.zero)),
            sum: self.sum,
            reset_hint: 3,
            positive_spans,
            positive_counts,
            negative_spans,
            negative_counts,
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
}

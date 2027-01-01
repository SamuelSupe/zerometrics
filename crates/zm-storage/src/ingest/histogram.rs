use crate::{
    kernel::STALE_BITS,
    wire::{Count, Histogram, Span, ZeroCount},
};
use anyhow::{Context, Result, ensure};

const MAX_BUCKETS: usize = 1_000_000;
const MAX_ZERO_SPANS: usize = 16;

fn side(
    spans: &[Span],
    deltas: &[i64],
    counts: &[f64],
    floating: bool,
    custom: Option<usize>,
) -> Result<u128> {
    ensure!(spans.len() <= MAX_BUCKETS, "too many histogram spans");
    let (mut pos, mut n, mut zero_spans) = (0i64, 0usize, 0usize);
    for (i, span) in spans.iter().enumerate() {
        ensure!(
            (i == 0 && custom.is_none()) || span.offset >= 0,
            "negative span gap"
        );
        if span.length == 0 {
            zero_spans += 1;
            ensure!(
                zero_spans <= MAX_ZERO_SPANS,
                "too many empty histogram spans"
            );
        }
        pos += span.offset as i64 + span.length as i64;
        ensure!(
            pos <= i32::MAX as i64 && pos >= i32::MIN as i64,
            "histogram index out of range"
        );
        if let Some(bounds) = custom {
            ensure!(pos <= bounds as i64 + 1, "bucket outside explicit bounds");
        }
        n = n
            .checked_add(span.length as usize)
            .filter(|&total| total <= MAX_BUCKETS)
            .context("too many histogram buckets")?;
    }
    if floating {
        ensure!(
            n == counts.len()
                && deltas.is_empty()
                && counts.iter().all(|v| v.is_finite() && *v >= 0.),
            "invalid floating-point bucket counts"
        );
        return Ok(0);
    }
    ensure!(
        counts.is_empty() && deltas.len() == n,
        "bucket length mismatch"
    );
    let (mut previous, mut total) = (0i64, 0u128);
    for &delta in deltas {
        previous = previous
            .checked_add(delta)
            .context("bucket count overflow")?;
        ensure!(previous >= 0, "negative bucket count");
        total += previous as u128;
    }
    Ok(total)
}

pub fn validate(h: &Histogram) -> Result<()> {
    ensure!(
        (-4..=8).contains(&h.schema) || h.schema == -53,
        "unsupported native histogram schema"
    );
    ensure!(
        (0..=3).contains(&h.reset_hint) && h.zero_threshold.is_finite() && h.zero_threshold >= 0.,
        "invalid histogram reset or zero threshold"
    );
    let float = matches!(h.count, Some(Count::Float(_)));
    let zero = match h.zero_count {
        None => 0,
        Some(ZeroCount::Int(n)) => {
            ensure!(!float, "zero count mismatch");
            n
        }
        Some(ZeroCount::Float(n)) => {
            ensure!(
                float && n.is_finite() && n >= 0. && (h.schema != -53 || n == 0.),
                "zero count mismatch"
            );
            0
        }
    };
    let custom = if h.schema == -53 {
        ensure!(
            h.negative_spans.is_empty() && zero == 0 && h.zero_threshold == 0.,
            "invalid custom histogram"
        );
        ensure!(
            h.custom_values.iter().all(|v| v.is_finite())
                && h.custom_values.windows(2).all(|v| v[0] < v[1]),
            "non-increasing explicit bounds"
        );
        Some(h.custom_values.len())
    } else {
        ensure!(
            h.custom_values.is_empty(),
            "exponential histogram with custom bounds"
        );
        None
    };
    let sum = side(
        &h.negative_spans,
        &h.negative_deltas,
        &h.negative_counts,
        float,
        None,
    )? + side(
        &h.positive_spans,
        &h.positive_deltas,
        &h.positive_counts,
        float,
        custom,
    )? + zero as u128;
    if h.sum.to_bits() != STALE_BITS {
        let bucketless_custom =
            h.schema == -53 && h.positive_spans.is_empty() && h.custom_values.is_empty();
        match h.count.unwrap_or(Count::Int(0)) {
            Count::Int(n) => ensure!(
                bucketless_custom
                    || if h.sum.is_nan() {
                        sum <= n as u128
                    } else {
                        sum == n as u128
                    },
                "bucket counts do not match total"
            ),
            Count::Float(n) => ensure!(n.is_finite() && n >= 0., "invalid floating-point count"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn explicit_float_histograms_cannot_have_a_zero_bucket() {
        let mut h = Histogram {
            schema: -53,
            count: Some(Count::Float(1.)),
            zero_count: Some(ZeroCount::Float(0.)),
            custom_values: vec![1.],
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_counts: vec![1.],
            ..Default::default()
        };
        validate(&h).unwrap();
        h.zero_count = Some(ZeroCount::Float(0.5));
        assert!(validate(&h).is_err());
        h.schema = 0;
        h.custom_values.clear();
        validate(&h).unwrap();
    }

    #[test]
    fn rejects_nonfinite_zero_threshold_oversized_spans_and_bucket_overflows() {
        for bad_zt in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -0.01] {
            let h = Histogram {
                schema: 0,
                zero_threshold: bad_zt,
                ..Default::default()
            };
            assert!(validate(&h).is_err(), "zero_threshold={bad_zt:?}");
        }
        let huge = Histogram {
            schema: 0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1_000_001,
            }],
            ..Default::default()
        };
        assert!(validate(&huge).is_err());
        let overflow = Histogram {
            schema: 0,
            count: Some(Count::Int(1)),
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            positive_deltas: vec![i64::MAX, 1],
            ..Default::default()
        };
        assert!(validate(&overflow).is_err());
    }
}

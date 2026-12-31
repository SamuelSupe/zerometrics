//! Sliding ranges share only complete steps of an eligible, immutable result.
//! Go decides eligibility from the parsed AST. It evaluates the full lookback
//! at every new step, including any counter resets across the overlap.
use super::{Entries, Evaluation, Key, Parameters, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Clone, Copy)]
pub struct Scan {
    pub bytes: usize,
    pub series: usize,
    pub sample_limit: usize,
}

pub struct Prefix {
    pub next_ms: i64,
    steps: usize,
    advance: usize,
    body: bytes::Bytes,
    scan: Scan,
}

impl Entries {
    pub(super) fn previous(&self, key: &Key, version: u64, before: i64) -> Option<Prefix> {
        let p = key.params;
        let step = p.step_ns / 1_000_000;
        let width = p.end_ms.checked_sub(p.start_ms)?;
        if p.limit != 0
            || p.end_ms >= before
            || step <= 0
            || p.step_ns % 1_000_000 != 0
            || width <= 0
            || width % step != 0
        {
            return None;
        }
        let steps = usize::try_from(width / step).ok()?.checked_add(1)?;
        let (advance, next_ms, entry, scan) = self
            .results
            .iter()
            .filter_map(|(old, entry)| {
                let scan = entry.scan?;
                if old.epoch != key.epoch
                    || entry.version > version
                    || old.expression != key.expression
                {
                    return None;
                }
                let delta = p.end_ms.checked_sub(old.params.end_ms)?;
                if delta <= 0 || delta % step != 0 || delta > width / 2 {
                    return None;
                }
                let shifted = Parameters {
                    start_ms: old.params.start_ms.checked_add(delta)?,
                    end_ms: p.end_ms,
                    ..old.params
                };
                (p == shifted).then_some((
                    (delta / step) as usize,
                    old.params.end_ms.checked_add(step)?,
                    entry,
                    scan,
                ))
            })
            .min_by_key(|item| item.0)?;
        Some(Prefix {
            next_ms,
            steps,
            advance,
            body: entry.body.clone(),
            scan,
        })
    }
}

impl Prefix {
    pub(super) fn join(
        self,
        tail: Evaluation,
        snapshot: &Snapshot,
        end: i64,
    ) -> Option<Evaluation> {
        self.join_with_limits(
            tail,
            snapshot.config().query_memory_mib * 1024 * 1024,
            snapshot.config().query_max_series,
            end,
        )
    }

    pub fn join_with_limits(
        self,
        mut tail: Evaluation,
        max_bytes: usize,
        max_series: usize,
        end: i64,
    ) -> Option<Evaluation> {
        let scan = tail.scan?;
        if tail.status != 200 || tail.through != end || tail.body.len() > super::MAX_ENTRY_BYTES {
            return None;
        }
        // Deliberately count every shared input twice. For one float range
        // function and at most one reduction, the input plus all per-series
        // steps, reduction outputs and scratch vectors fit under this bound.
        // Refresh from the full range once the conservative bound grows large.
        let bytes = self.scan.bytes.checked_add(scan.bytes)?;
        let series = self.scan.series.checked_add(scan.series)?;
        let steps = self.steps.checked_mul(series)?.checked_mul(8)?;
        if bytes > max_bytes
            || series > max_series
            || steps.checked_add(bytes / 16)? > scan.sample_limit
        {
            return None;
        }
        tail.body = merge(&self.body, &tail.body, self.steps, self.advance)?;
        tail.scan = Some(Scan {
            bytes,
            series,
            ..scan
        });
        Some(tail)
    }
}

// Preserve the exact timestamp tokens and float strings. A changed group,
// sparse curve, histogram, annotation, or new response field forces a miss.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Response<'a> {
    status: &'a str,
    #[serde(borrow)]
    data: Matrix<'a>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Matrix<'a> {
    #[serde(borrow)]
    result: Vec<Curve<'a>>,
    #[serde(rename = "resultType")]
    kind: &'a str,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Curve<'a> {
    metric: &'a RawValue,
    #[serde(borrow)]
    values: Vec<&'a RawValue>,
}

fn merge<'a>(prefix: &'a [u8], tail: &'a [u8], steps: usize, advance: usize) -> Option<Vec<u8>> {
    let mut old: Response<'a> = serde_json::from_slice(prefix).ok()?;
    let new: Response<'a> = serde_json::from_slice(tail).ok()?;
    if old.status != "success"
        || new.status != "success"
        || old.data.kind != "matrix"
        || new.data.kind != "matrix"
        || old.data.result.is_empty()
        || old.data.result.len() != new.data.result.len()
    {
        return None;
    }
    for (a, b) in old.data.result.iter_mut().zip(new.data.result) {
        if a.metric.get() != b.metric.get() || a.values.len() != steps || b.values.len() != advance
        {
            return None;
        }
        a.values.drain(..advance);
        a.values.extend(b.values);
    }
    serde_json::to_vec(&old).ok()
}

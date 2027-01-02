//! Sliding ranges share only complete steps of an eligible, immutable result.
use super::{Entries, Evaluation, Key, Snapshot};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Clone, Copy)]
pub struct Scan(pub usize, pub usize, pub usize);
pub struct Prefix {
    pub next_ms: i64,
    state: (usize, usize, Scan, bytes::Bytes),
}
impl Entries {
    pub(super) fn previous(&self, key: &Key, ver: u64, before: i64) -> Option<Prefix> {
        let p = key.3;
        let (step, width) = (p.step_ns / 1_000_000, p.end_ms.checked_sub(p.start_ms)?);
        let ok = p.limit == 0 && p.end_ms < before && step > 0 && p.step_ns % 1_000_000 == 0;
        if !ok || width <= 0 || width % step != 0 {
            return None;
        }
        let steps = usize::try_from(width / step).ok()?.checked_add(1)?;
        let mut best: Option<(usize, i64, &bytes::Bytes, Scan)> = None;
        for (old, e) in &self.results {
            let (Some(scan), Some(delta)) = (e.2, p.end_ms.checked_sub(old.3.end_ms)) else {
                continue;
            };
            let same = old.0 == key.0 && old.1 == key.1 && e.0 <= ver && old.2 == key.2;
            if !same || delta <= 0 || delta % step != 0 || delta > width / 2 {
                continue;
            }
            let Some(s) = old.3.start_ms.checked_add(delta) else {
                continue;
            };
            let Some(next) = old.3.end_ms.checked_add(step) else {
                continue;
            };
            let mut sh = old.3;
            (sh.start_ms, sh.end_ms) = (s, p.end_ms);
            let adv = (delta / step) as usize;
            if p == sh && best.is_none_or(|b| adv < b.0) {
                best = Some((adv, next, &e.1, scan));
            }
        }
        let (adv, next_ms, body, scan) = best?;
        let state = (steps, adv, scan, body.clone());
        Some(Prefix { next_ms, state })
    }
}
impl Prefix {
    pub(super) fn join(self, tail: Evaluation, s: &Snapshot, end: i64) -> Option<Evaluation> {
        let c = s.config();
        self.join_with_limits(tail, c.query_memory_mib << 20, c.query_max_series, end)
    }
    pub fn join_with_limits(
        self,
        mut tail: Evaluation,
        max_b: usize,
        max_s: usize,
        end: i64,
    ) -> Option<Evaluation> {
        let (mut scan, (steps, adv, pscan, body)) = (tail.scan?, self.state);
        if tail.status != 200 || tail.through != end || tail.body.len() > super::MAX_ENTRY_BYTES {
            return None;
        }
        let bytes = pscan.0.checked_add(scan.0)?;
        let series = pscan.1.checked_add(scan.1)?;
        let pts = steps.checked_mul(series)?.checked_mul(8)?;
        let used = pts.checked_add(bytes / 16)?;
        if bytes > max_b || series > max_s || used > scan.2 {
            return None;
        }
        tail.body = merge(&body, &tail.body, steps, adv)?;
        (scan.0, scan.1) = (bytes, series);
        tail.scan = Some(scan);
        Some(tail)
    }
}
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
fn merge<'a>(prefix: &'a [u8], tail: &'a [u8], steps: usize, adv: usize) -> Option<Vec<u8>> {
    let mut old: Response<'a> = serde_json::from_slice(prefix).ok()?;
    let new: Response<'a> = serde_json::from_slice(tail).ok()?;
    let hdr = (old.status, new.status, old.data.kind, new.data.kind);
    let (a, b) = (&mut old.data.result, new.data.result);
    if hdr != ("success", "success", "matrix", "matrix") || a.is_empty() || a.len() != b.len() {
        return None;
    }
    for (a, b) in a.iter_mut().zip(b) {
        if a.metric.get() != b.metric.get() || a.values.len() != steps || b.values.len() != adv {
            return None;
        }
        a.values.drain(..adv);
        a.values.extend(b.values);
    }
    serde_json::to_vec(&old).ok()
}

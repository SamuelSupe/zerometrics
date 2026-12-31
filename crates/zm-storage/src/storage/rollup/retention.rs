//! Expiry and its per-stream boundary state are a single manifest transaction.
use super::super::segment::{self, Cursor};
use super::*;
use crate::model::SampleRef;
use smallvec::SmallVec;

fn carry(s: &Snapshot, id: u32, p: &Point) -> bool {
    if p.as_ref().is_delta() {
        return true;
    }
    if !s.core.tiers.enabled() {
        return false;
    }
    if p.as_ref().histogram().is_some() {
        return true;
    }
    let cat = s.core.catalog.read();
    let name = cat.label(id, NAME);
    s.core
        .tiers
        .policies
        .iter()
        .any(|policy| kind_for(s, name, policy.rule(name), false, false) == MetricKind::Counter)
}

fn rewrite(s: &Snapshot, inputs: &[Arc<Segment>], before: i64) -> Result<(Part, Part)> {
    let dir = &s.config().data_dir;
    let key = worker::nonce();
    let mut cursors = inputs
        .iter()
        .chain(&s.state.boundary)
        .map(|p| Cursor::new(p))
        .collect::<Result<Vec<_>>>()?;
    let mut points = vec![];
    let mut newpart = None;
    let boundary = segment::generate(dir, format!("prefix-{key:x}.zms"), 0, |prefix| {
        newpart = Some(segment::generate(
            dir,
            format!("retained-{key:x}.zms"),
            0,
            |recent| {
                while let Some(id) = cursors.iter().filter_map(Cursor::id).min() {
                    ensure!(!s.core.stopping.load(Relaxed), "shutting down");
                    points.clear();
                    for c in &mut cursors {
                        if c.id() == Some(id) {
                            c.take(&mut points)?;
                        }
                    }
                    if !points.is_sorted_by_key(|p| p.ts) {
                        points.sort_unstable_by_key(|p| p.ts);
                    }
                    let split = points.partition_point(|p| p.ts < before);
                    if split > 0 && carry(s, id, &points[split - 1]) {
                        let expired = &mut points[..split];
                        if expired[0].as_ref().is_delta() {
                            crate::delta::fold_prefix(expired)?;
                        }
                        prefix.add(id, &[expired[split - 1].as_ref()])?;
                    }
                    if split < points.len() {
                        let tail: SmallVec<[SampleRef<'_>; 64]> =
                            points[split..].iter().map(Point::as_ref).collect();
                        recent.add(id, &tail)?;
                    }
                }
                Ok(())
            },
        )?);
        Ok(())
    })?;
    Ok((boundary, newpart.unwrap()))
}

pub(super) fn due(core: &Core, s: &Snapshot, limit: i64) -> Result<bool> {
    let retention = core.config.raw_retention;
    if retention.is_zero() {
        return Ok(false);
    }
    let now = s.now;
    let cutoff = now.saturating_sub(retention.as_millis() as i64).min(limit);
    let previous = s.state.retained_from;
    let interval = (retention.as_millis() as i64 / 10).clamp(100, 60_000);
    if cutoff.saturating_sub(previous) < interval {
        return Ok(false);
    }
    let inputs: Vec<_> = s
        .state
        .segments
        .iter()
        .filter(|p| p.part.min < cutoff)
        .cloned()
        .collect();
    if inputs.is_empty() {
        return Ok(false);
    }
    let dir = &core.config.data_dir;
    let (prefix, tail) = rewrite(s, &inputs, cutoff)?;
    let old = |file: &str| inputs.iter().any(|p| p.part.file == file);
    {
        let mut manifest = core.manifest.lock();
        if core.tiers.fence.load(Relaxed) < cutoff
            || !inputs
                .iter()
                .all(|p| manifest.parts.iter().any(|q| p.part.file == q.file))
        {
            checkpoint::remove(dir, &prefix.file);
            checkpoint::remove(dir, &tail.file);
            return Ok(false);
        }
        let mut next = manifest.clone();
        let s_time = s.now;
        for s in &inputs {
            if let Some(r) = next.book.raw.remove(&s.part.file) {
                if let Some(b) = &core.config.archive {
                    b.track(&r.object);
                }
                next.book.retire((*r.object).clone(), s_time);
            }
        }
        next.retained_from = Some(cutoff);
        next.parts.retain(|p| !old(&p.file));
        next.boundary = (prefix.count > 0).then(|| prefix.clone());
        let boundary = next
            .boundary
            .clone()
            .map(|p| Segment::open(dir, p).map(Arc::new))
            .transpose()?;
        let mut kept = None;
        if tail.count > 0 {
            kept = Some(Arc::new(Segment::open(dir, tail.clone())?));
            next.parts.push(tail.clone());
        }
        next.publish(dir)?;
        *manifest = next;
        let mut state = core.view.write();
        state.boundary = boundary;
        state.retained_from = cutoff;
        state.segments.retain(|p| !old(&p.part.file));
        state.segments.extend(kept);
    }
    if prefix.count == 0 {
        checkpoint::remove(dir, &prefix.file);
    }
    if tail.count == 0 {
        checkpoint::remove(dir, &tail.file);
    }
    for p in inputs.iter().chain(&s.state.boundary) {
        checkpoint::remove(dir, &p.part.file);
    }
    tracing::info!(
        cutoff,
        kept = tail.count,
        boundaries = prefix.count,
        "reclaimed expired samples"
    );
    Ok(true)
}

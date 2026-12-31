//! Keep every physical stream belonging to a logical HA series in the
//! same reduction pass, including sources created far apart in the log.
use super::*;
use crate::{history as merge, storage::selection::Selected, tenant::Ha};

pub(super) fn batches(
    s: &Snapshot,
    ids: impl ExactSizeIterator<Item = u32>,
) -> Option<Vec<Vec<u32>>> {
    let ha = s.config().cluster_ha.as_ref()?;
    let cat = s.core.catalog.read();
    let mut groups = hashbrown::HashMap::new();
    let mut chunks = vec![vec![]; ids.len().div_ceil(1024)];
    for (i, id) in ids.enumerate() {
        let raw = cat.key(id);
        let key = ha.logical(&raw).into_owned();
        let chunk = *groups.entry(key).or_insert(i / 1024);
        chunks[chunk].push(id);
    }
    Some(chunks)
}

struct Stream {
    first: usize,
    previous: Vec<Point>,
    data: Vec<(String, Vec<Point>)>,
}
pub(super) fn resolve(
    s: &Snapshot,
    ha: &Ha,
    ids: &[u32],
    start: i64,
    through: i64,
    prior: &mut [Option<Point>],
    deltas: &mut [bool],
) -> Result<Vec<Selected>> {
    let lo = ha.start(start);
    let rows = s.replica_rows_from(ids, lo, through, usize::MAX, || Ok(()))?;
    let before = s.previous(ids, lo)?;
    let mut streams = BTreeMap::new();
    {
        let cat = s.core.catalog.read();
        for (i, ((&id, (mut selected, prefix, _)), previous)) in
            ids.iter().zip(rows).zip(before).enumerate()
        {
            let key = cat.key(id);
            let group = streams
                .entry(ha.logical(&key).into_owned())
                .or_insert_with(|| Stream {
                    first: i,
                    previous: Vec::new(),
                    data: Vec::new(),
                });
            let rows = std::mem::take(selected.detailed());
            if let Some(p) = prefix.or_else(|| previous.filter(|p| !p.as_ref().is_delta())) {
                group.previous.push(p);
            }
            group
                .data
                .push((ha.source(&key).unwrap_or("").to_owned(), rows));
        }
    }
    let mut out: Vec<_> = (0..ids.len())
        .map(|_| Selected::Plain(Vec::new()))
        .collect();
    for (_, g) in streams {
        let (mut points, mut previous) = merge::history(ha.resolve(g.data), g.previous)?;
        if points.first().is_some_and(|p| p.as_ref().is_delta()) {
            if let Some(p) = previous.take() {
                points.insert(0, p);
            }
            crate::delta::accumulate(&mut points)?;
            deltas[g.first] = true;
        }
        let n = points.partition_point(|p| p.ts < start);
        let selected = points.split_off(n);
        prior[g.first] = points.pop().or(previous);
        out[g.first] = Selected::Detailed(selected);
    }
    Ok(out)
}

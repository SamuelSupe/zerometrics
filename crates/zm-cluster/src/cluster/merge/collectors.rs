use super::*;
use crate::tenant::Ha;

struct Logical {
    order: Order,
    floor: i64,
    previous: Vec<Point>,
    streams: Vec<(String, Vec<Point>)>,
}

// Preserve physical identity through the RF vote. Counting samples from
// different scrapers as extra votes would let a minority override a quorum.
pub(super) fn project(
    inputs: BTreeMap<Vec<u8>, Vec<Source>>,
    ha: &Ha,
    check: &impl Fn() -> Result<()>,
) -> Result<BTreeMap<Vec<u8>, Vec<Source>>> {
    let mut groups = BTreeMap::new();
    let mut scratch = Vec::new();
    for (key, sources) in inputs {
        check()?;
        let first = sources.first().context("empty replica set")?;
        let group = groups
            .entry(ha.logical(&key).into_owned())
            .or_insert_with(|| Logical {
                order: first.order,
                floor: first.floor,
                previous: Vec::new(),
                streams: Vec::new(),
            });
        let mut data = Vec::new();
        let mut prefixes = Vec::new();
        for s in sources {
            group.order = group.order.min(s.order);
            group.floor = group.floor.max(s.floor);
            if let Some(prefix) = s.prefix {
                prefixes.push(prefix);
            }
            if s.count != 0 {
                Columns::unpack(&s.packed, s.count as usize, &mut scratch, |pairs| {
                    data.extend(pairs.iter().map(|&[ts, bits]| Point {
                        ts: ts as i64,
                        bits,
                        detail: Box::default(),
                    }))
                })?;
            } else {
                data.extend(s.points)
            }
        }
        let (data, prefix) = history(data, prefixes)?;
        if let Some(prefix) = prefix {
            group.previous.push(prefix);
        }
        group
            .streams
            .push((ha.source(&key).unwrap_or("").to_owned(), data));
    }
    groups
        .into_iter()
        .map(|(key, g)| {
            check()?;
            let (points, prefix) = history(ha.resolve(g.streams), g.previous)?;
            Ok((
                key,
                vec![Source {
                    order: g.order,
                    floor: g.floor,
                    points,
                    prefix,
                    key: Vec::new(),
                    packed: Vec::new(),
                    count: 0,
                }],
            ))
        })
        .collect()
}

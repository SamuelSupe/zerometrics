//! Merge logical exports using a temporary ordered index. Dictionary IDs
//! and file boundaries can differ on every node. Keep only the current
//! series and a bounded output frame in memory.
use super::*;
use crate::history::history;
use redb::{Database, Durability, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::io::BufWriter;

const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");
const IDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("ids");
type WindowKey<'a> = (&'a str, i64, &'a [u8]);
const WINDOWS: TableDefinition<WindowKey, &[u8]> = TableDefinition::new("windows");

fn merge_series(mut rows: Vec<Series>, retained: i64) -> Result<Series> {
    let mut row = rows.pop().context("missing replica row")?;
    let mut anchors = Vec::new();
    anchors.extend(row.boundary.take());
    for other in rows {
        row.order = row.order.min(other.order);
        if other.last.end_ns() > row.last.end_ns() {
            row.last = other.last;
        }
        anchors.extend(other.boundary);
        row.points.extend(other.points);
    }
    (row.points, row.boundary) = history(row.points, anchors)?;
    let mut split = row.points.partition_point(|p| p.ts < retained);
    if split > 0 && row.points[0].as_ref().is_delta() {
        // A copy missing this series could have advanced the tenant cutoff
        // farther than any of its Delta owners. Fold the uncovered tail once.
        if let Some(prior) = row.boundary.take() {
            row.points.insert(0, prior);
            split += 1;
        }
        crate::delta::fold_prefix(&mut row.points[..split])?;
        row.boundary = row.points.drain(..split).next_back();
    } else {
        row.points.drain(..split);
    }
    if let Some(last) = row.points.last() {
        row.last = Last::from_sample(last.as_ref());
    }
    Ok(row)
}
/// A temporary handoff is usually a strict subset of the other histories.
/// Compare each source to the union. A missing event invalidates that source's
/// later windows (including counters and Delta), not another complete copy.
fn resolve_row(
    versions: Vec<(usize, Series)>,
    retained: i64,
    through: &mut [i64],
) -> Result<Series> {
    let Some((_, first)) = versions.first() else {
        anyhow::bail!("missing row")
    };
    // Only a divergent row with rollups needs a second copy of its inputs.
    let compare = !through.is_empty()
        && (versions.len() != through.len()
            || versions
                .iter()
                .skip(1)
                .any(|(_, r)| r.points != first.points || r.boundary != first.boundary));
    let mut inputs = Vec::new();
    if compare {
        inputs.resize(through.len(), None);
        for (source, row) in &versions {
            let keep = row.points.partition_point(|p| p.ts < retained);
            inputs[*source] = Some((row.points[keep..].to_vec(), row.boundary.clone()));
        }
    }
    let rows = versions.into_iter().map(|(_, row)| row).collect();
    let merged = merge_series(rows, retained)?;
    for (until, source) in through.iter_mut().zip(inputs) {
        let (points, boundary) = source.unwrap_or_default();
        if boundary != merged.boundary {
            *until = (*until).min(retained);
            continue;
        }
        let n = points
            .iter()
            .zip(&merged.points)
            .take_while(|(a, b)| a == b)
            .count();
        for p in points.get(n).into_iter().chain(merged.points.get(n)) {
            *until = (*until).min(p.ts);
        }
    }
    Ok(merged)
}
fn identical_column(mut all: Vec<Column>) -> Result<Column> {
    let first = all.pop().context("missing window column")?;
    for other in all {
        if first.data != other.data {
            let decode = |col: &Column| -> Result<Vec<Point>> {
                let mut points = vec![];
                crate::storage::codec::decode(&col.data, i64::MIN, i64::MAX, &mut points)?;
                Ok(points)
            };
            ensure!(
                decode(&first)? == decode(&other)?,
                "conflicting sealed rollup without a verified raw prefix"
            );
        }
    }
    Ok(first)
}
pub fn merge(paths: &[PathBuf], dest: &Path, tiers: &[crate::config::Tier]) -> Result<Piece> {
    let src = paths.first().context("empty replica set")?;
    let first = Piece::inspect(src)?;
    if paths.iter().skip(1).all(|p| first.verify(p).is_ok()) {
        let mut writer = File::create_new(dest)?;
        std::io::copy(&mut File::open(src)?, &mut writer)?;
        writer.sync_all()?;
        return Ok(first);
    }
    let scratch = TempDir::new_in(dest.parent().context("missing output directory")?)?;
    let db = Database::builder()
        .set_cache_size(32 << 20)
        .create(scratch.path().join("merge.redb"))?;
    let mut tx = db.begin_write()?;
    tx.set_durability(Durability::None)?;
    let mut rows = tx.open_table(ROWS)?;
    let mut windows = tx.open_table(WINDOWS)?;
    let mut header: Option<Header> = None;
    for (source, path) in paths.iter().enumerate() {
        let mut input = BufReader::new(File::open(path)?);
        let h = read_header(&mut input)?;
        ensure!(h.replicated, "expected a replica export");
        if let Some(prev) = &mut header {
            ensure!(
                prev.identity == h.identity
                    && prev.policy == h.policy
                    && prev.metadata == h.metadata,
                "incompatible replica export"
            );
            prev.retained = prev.retained.max(h.retained);
            prev.sealed = prev.sealed.max(h.sealed);
        } else {
            header = Some(h);
        }
        loop {
            match read_frame(&mut input)? {
                Frame::Rows(batch) => {
                    for row in batch {
                        let mut versions = rows
                            .get(row.key.as_slice())?
                            .map(|v| wire::decode::<Vec<(usize, Series)>>(v.value()))
                            .transpose()?
                            .unwrap_or_default();
                        versions.push((source, row));
                        rows.insert(
                            versions[0].1.key.as_slice(),
                            wire::encode(&versions)?.as_slice(),
                        )?;
                    }
                }
                Frame::Window {
                    tier,
                    end,
                    remote,
                    columns,
                } => {
                    let marker = (tier.as_str(), end, &[][..]);
                    let (was_remote, mut present) = windows
                        .get(marker)?
                        .map(|v| wire::decode::<(bool, Vec<usize>)>(v.value()))
                        .transpose()?
                        .unwrap_or_default();
                    if present.last() != Some(&source) {
                        present.push(source);
                        windows.insert(
                            marker,
                            wire::encode(&(remote || was_remote, present))?.as_slice(),
                        )?;
                    }
                    for col in columns {
                        let key = (tier.as_str(), end, col.key.as_slice());
                        let mut versions = windows
                            .get(key)?
                            .map(|v| wire::decode::<Vec<(usize, Column)>>(v.value()))
                            .transpose()?
                            .unwrap_or_default();
                        versions.push((source, col));
                        windows.insert(
                            (tier.as_str(), end, versions[0].1.key.as_slice()),
                            wire::encode(&versions)?.as_slice(),
                        )?;
                    }
                }
                Frame::End => break,
                _ => anyhow::bail!("logical merge requires self-contained replica exports"),
            }
        }
        check_end(&mut input)?;
    }
    let mut h = header.context("missing header")?;
    h.series = u32::try_from(rows.len()?)?;
    let retained = h.retained;
    let mut out = BufWriter::new(File::create_new(dest)?);
    write_frame(&mut out, &Frame::Start(h))?;
    let mut ids = tx.open_table(IDS)?;
    let mut batch = vec![];
    let mut size = 0;
    let mut through = if tiers.is_empty() {
        vec![]
    } else {
        vec![i64::MAX; paths.len()]
    };
    for (index, item) in rows.iter()?.enumerate() {
        let (k, v) = item?;
        let row = resolve_row(wire::decode(v.value())?, retained, &mut through)?;
        ids.insert(
            k.value(),
            wire::encode(&(index as u32, row.order))?.as_slice(),
        )?;
        size += row.frame_bytes();
        batch.push(row);
        if (index + 1).is_multiple_of(128) || size >= 1 << 20 {
            write_frame(&mut out, &Frame::Rows(std::mem::take(&mut batch)))?;
            size = 0;
        }
    }
    if !batch.is_empty() {
        write_frame(&mut out, &Frame::Rows(batch))?;
    }
    let mut group: Option<(WindowFrames, bool)> = None;
    for item in windows.iter()? {
        let (k, v) = item?;
        let (tier, end, key) = k.value();
        if key.is_empty() {
            if let Some((previous, _)) = group.take() {
                previous.finish(&mut out)?;
            }
            let step = tiers
                .iter()
                .find(|p| p.name == tier)
                .context("unknown archive tier")?
                .interval
                .as_millis() as i64;
            // The ordinary window reader computes an absent window from the
            // merged input immediately. Local maintenance later seals it.
            // Before the retention boundary the raw input cannot be rebuilt.
            // Require the surviving sealed columns to agree in that case.
            let historical = end.saturating_sub(step) < retained;
            let (remote, present): (bool, Vec<usize>) = wire::decode(v.value())?;
            if historical || present.iter().any(|&src| through[src] >= end) {
                group = Some((
                    WindowFrames::begin(&mut out, tier, end, remote)?,
                    historical,
                ));
            }
            continue;
        }
        let Some((g, historical)) = group.as_mut() else {
            continue;
        };
        ensure!(g.tier == tier && g.end == end, "wrong window group");
        let versions: Vec<(usize, Column)> = wire::decode(v.value())?;
        let columns: Vec<_> = versions
            .into_iter()
            .filter(|(src, _)| *historical || through[*src] >= end)
            .map(|(_, col)| col)
            .collect();
        if columns.is_empty() {
            continue;
        }
        let mut col = identical_column(columns)?;
        (col.id, col.order) =
            wire::decode(ids.get(key)?.context("missing remapped source")?.value())?;
        g.push(&mut out, col)?;
    }
    if let Some((g, _)) = group {
        g.finish(&mut out)?;
    }
    write_frame(&mut out, &Frame::End)?;
    out.flush()?;
    out.get_ref().sync_all()?;
    Piece::inspect(dest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(start: u64, end: i64, value: f64) -> Point {
        let mut detail = vec![crate::model::DELTA];
        detail.extend_from_slice(&(start * 1_000_000 + 87).to_le_bytes());
        detail.extend_from_slice(&87u32.to_le_bytes());
        Point {
            ts: end,
            bits: value.to_bits(),
            detail: detail.into_boxed_slice(),
        }
    }

    #[test]
    fn tenant_cutoff_ahead_of_sparse_delta_copies_preserves_continuity() {
        // A third copy advanced retention before it ever saw this series.
        // Its tenant-wide cutoff falls between two events in these copies.
        let source = |boundary, points: Vec<Point>| Series {
            key: vec![1],
            order: Order::default(),
            last: Last::from_sample(points.last().unwrap().as_ref()),
            boundary,
            points,
        };
        let first = delta(1, 2, 1.);
        let second = delta(2, 3, 2.);
        let third = delta(3, 4, 4.);
        let before = source(None, vec![first.clone(), second.clone(), third.clone()]);
        let after = source(Some(first), vec![second, third.clone()]);
        let merged = merge_series(vec![before, after], 4).unwrap();
        assert_eq!(merged.points, [third]);
        assert_eq!(merged.boundary, Some(delta(1, 3, 3.)));
        let incompatible = source(Some(delta(1, 3, 9.)), merged.points.clone());
        assert!(merge_series(vec![merged, incompatible], 4).is_err());
    }
}

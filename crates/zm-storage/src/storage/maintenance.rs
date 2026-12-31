use super::{
    Core, checkpoint,
    head::{Head, Last},
    segment::{self, Segment},
};
use anyhow::{Context, Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use parking_lot::RwLock;
use std::{
    sync::{
        Arc,
        atomic::Ordering::{Relaxed, Release},
    },
    time::Instant,
};

pub(super) struct Seal {
    pub number: u64,
    pub head: Arc<RwLock<Head>>,
    pub series: usize,
    pub total: u64,
}

// The checkpoint worker advances its own high-water marks in order.
// Freezing a head never copies the entire live index on the commit thread.
pub(super) fn checkpoints(
    core: Arc<Core>,
    rx: Receiver<Seal>,
    merge: Sender<()>,
    mut latest: Vec<Last>,
) {
    while let Ok(task) = rx.recv() {
        if let Err(error) = checkpoint_one(&core, task, &mut latest) {
            core.fail(error.context("checkpoint failed"));
            break;
        }
        let _ = merge.try_send(());
    }
}

pub(super) fn checkpoint_one(core: &Core, task: Seal, latest: &mut Vec<Last>) -> Result<()> {
    checkpoint_paced(core, task, latest, 0)
}
pub(super) fn checkpoint_paced(
    core: &Core,
    task: Seal,
    latest: &mut Vec<Last>,
    rate: usize,
) -> Result<()> {
    let start = Instant::now();
    let n = task.number;
    let dir = &core.config.data_dir;
    let head = task.head.read();
    let mut parts = vec![];
    latest.resize(task.series, Last::default());
    let use_zstd = core.config.segment_compression.use_zstd(0);
    if head.len() != head.late {
        parts.push(segment::seal(
            dir,
            format!("part-{n:016x}-0.zms"),
            &head,
            false,
            latest,
            rate,
            use_zstd,
        )?);
    }
    if head.late > 0 {
        parts.push(segment::seal(
            dir,
            format!("part-{n:016x}-1.zms"),
            &head,
            true,
            latest,
            rate,
            use_zstd,
        )?);
    }
    let count = head.len();
    let min = head.min;
    drop(head);
    checkpoint::write_latest(dir, n, latest)?;
    {
        let mut manifest = core.manifest.lock();
        ensure!(manifest.through + 1 == n, "non-consecutive checkpoint");
        let mut next = manifest.clone();
        next.through = n;
        next.count = task.total;
        next.series = task.series;
        next.parts.extend(parts.iter().map(|p| p.part.clone()));
        core.tiers.advance(&mut next, min);
        #[cfg(feature = "fault-injection")]
        super::crash_at("checkpoint_before_commit");
        next.publish(dir)?;
        #[cfg(feature = "fault-injection")]
        super::crash_at("checkpoint_before_reclaim");
        *manifest = next;
        let mut state = core.view.write();
        core.tiers.invalidate(&mut state.rollups, min);
        state.segments.extend(parts);
        state.frozen.retain(|(id, _)| *id != n);
    }
    core.stats.checkpoint.store(n, Release);
    core.stats.checkpoint_count.fetch_add(1, Relaxed);
    checkpoint::remove(dir, &checkpoint::wal_name(n));
    #[cfg(feature = "fault-injection")]
    super::crash_at("checkpoint_after_reclaim");
    if n > 1 {
        checkpoint::remove(dir, &checkpoint::last_name(n - 1));
    }
    // Replicas rebuild their working file tree on every open. Its optional
    // postings cache would never be read or included in the local checkpoint.
    if !core.replicated
        && let Err(error) = super::dictionary::checkpoint_index(core)
    {
        tracing::warn!(%error,"inverted index checkpoint skipped");
    }
    tracing::info!(
        wal = n,
        points = count,
        elapsed_ms = start.elapsed().as_millis(),
        "published checkpoint"
    );
    Ok(())
}

const FAN_IN: usize = 6;
fn eligible(s: &Segment, level: u8, late: bool) -> bool {
    s.local() && s.part.level == level && s.part.late == late && s.part.count < 1_000_000_000
}

/// Include in-flight groups until the manifest transaction actually commits.
/// A group becomes eligible when the last of its inputs is created.
pub(super) fn backlog(parts: &[Arc<Segment>]) -> (u64, u64) {
    let now = super::now_ms();
    let mut oldest = now;
    let mut bytes = 0;
    for level in 0..4 {
        for late in [false, true] {
            let (mut count, mut size, mut created) = (0, 0, 0);
            for s in parts.iter().filter(|s| eligible(s, level, late)) {
                count += 1;
                size += s.part.size;
                created = created.max(s.created_ms);
                if count == FAN_IN {
                    bytes += size;
                    oldest = oldest.min(created);
                    (count, size, created) = (0, 0, 0);
                }
            }
        }
    }
    (bytes, now.saturating_sub(oldest) as u64)
}
pub(super) fn next_group(parts: &[Arc<Segment>]) -> Option<Vec<Arc<Segment>>> {
    for level in 0..4 {
        for late in [false, true] {
            let group: Vec<_> = parts
                .iter()
                .filter(|s| eligible(s, level, late))
                .take(FAN_IN)
                .cloned()
                .collect();
            if group.len() == FAN_IN {
                return Some(group);
            }
        }
    }
    None
}

pub(super) fn compactions(core: Arc<Core>, rx: Receiver<()>) {
    while rx.recv().is_ok() {
        loop {
            if core.stopping.load(Relaxed) {
                return;
            }
            let Some(group) = next_group(&core.view.read().segments) else {
                break;
            };
            if let Err(error) = compact(&core, &group, 0) {
                core.fail(error.context("compaction failed"));
                return;
            }
        }
    }
}

pub(super) fn compact(core: &Core, group: &[Arc<Segment>], rate: usize) -> Result<()> {
    let start = Instant::now();
    let dir = &core.config.data_dir;
    let level = group[0].part.level + 1;
    let first = group[0]
        .part
        .file
        .trim_end_matches(".zms")
        .split('-')
        .nth(1)
        .context("invalid segment filename")?;
    let file = format!(
        "part-{first}-{:x}-{level:x}.zms",
        u8::from(group[0].part.late)
    );
    let use_zstd = core.config.segment_compression.use_zstd(level);
    let merged = segment::merge(dir, file, group, level, i64::MIN, rate, use_zstd)?;
    let count = merged.part.count;
    let old = |name: &str| group.iter().any(|p| p.part.file == name);
    {
        let mut manifest = core.manifest.lock();
        // Expiry may have rewritten one of the selected inputs during this merge.
        if !group.iter().all(|s| {
            !manifest.book.raw.contains_key(&s.part.file)
                && manifest.parts.iter().any(|p| p.file == s.part.file)
        }) {
            checkpoint::remove(dir, &merged.part.file);
            return Ok(());
        }
        let mut next = manifest.clone();
        next.parts.retain(|p| !old(&p.file));
        next.parts.push(merged.part.clone());
        next.publish(dir)?;
        #[cfg(feature = "fault-injection")]
        super::crash_at("merge_before_reclaim");
        *manifest = next;
        let mut state = core.view.write();
        state.segments.retain(|p| !old(&p.part.file));
        state.segments.push(merged);
    }
    for part in group {
        checkpoint::remove(dir, &part.part.file);
    }
    core.stats.merges.fetch_add(1, Relaxed);
    tracing::info!(
        level,
        points = count,
        elapsed_ms = start.elapsed().as_millis(),
        "merged segments"
    );
    Ok(())
}

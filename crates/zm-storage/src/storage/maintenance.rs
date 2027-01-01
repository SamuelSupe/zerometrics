use super::{
    Core, checkpoint,
    head::{Head, LatestSummary},
    segment::{self, Segment},
};
use anyhow::{Context, Result, ensure};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use parking_lot::RwLock;
use std::{
    sync::{
        Arc,
        atomic::Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};

pub(super) struct Seal {
    pub number: u64,
    pub head: Arc<RwLock<Head>>,
    pub series: usize,
    pub total: u64,
    pub explicit: bool,
}

pub(super) fn checkpoints(
    core: Arc<Core>,
    rx: Receiver<Seal>,
    merge: Sender<()>,
    mut latest: LatestSummary,
) {
    while let Ok(task) = rx.recv() {
        if let Err(e) = checkpoint_one(&core, task, &mut latest) {
            core.fail(e.context("checkpoint failed"));
            break;
        }
        let _ = merge.try_send(());
    }
}

pub(super) fn checkpoint_one(core: &Core, task: Seal, latest: &mut LatestSummary) -> Result<()> {
    checkpoint_paced(core, task, latest, 0)
}

pub(super) fn checkpoint_paced(
    core: &Core,
    task: Seal,
    latest: &mut LatestSummary,
    rate: usize,
) -> Result<()> {
    let (start, n, dir, use_zstd) = (
        Instant::now(),
        task.number,
        &core.config.data_dir,
        core.config.segment_compression.use_zstd(0),
    );
    let head = task.head.read();
    let mut parts = vec![];
    latest.resize(task.series);
    for (late, present) in [(false, head.len() != head.late), (true, head.late > 0)] {
        if present {
            let name = format!("part-{n:016x}-{}.zms", u8::from(late));
            parts.push(segment::seal(
                dir,
                name,
                &head,
                late,
                latest,
                Some(&core.catalog),
                rate,
                use_zstd,
            )?);
        }
    }
    let (count, min) = (head.len(), head.min);
    drop(head);
    checkpoint::write_latest(dir, n, latest)?;
    {
        let mut manifest = core.manifest.lock();
        ensure!(manifest.through + 1 == n, "non-consecutive checkpoint");
        let mut next = manifest.clone();
        (next.through, next.count, next.series) = (n, task.total, task.series);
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
    if task.explicit {
        core.compact_l0_epoch.fetch_add(1, Release);
    }
    checkpoint::remove(dir, &checkpoint::wal_name(n));
    #[cfg(feature = "fault-injection")]
    super::crash_at("checkpoint_after_reclaim");
    if n > 1 {
        checkpoint::remove(dir, &checkpoint::last_name(n - 1));
    }
    if !core.replicated
        && let Err(error) = super::dictionary::checkpoint_index(core)
    {
        tracing::warn!(%error, "inverted index checkpoint skipped");
    }
    core.stats.checkpoint.store(n, Release);
    core.stats.checkpoint_count.fetch_add(1, Relaxed);
    tracing::info!(
        wal = n,
        points = count,
        elapsed_ms = start.elapsed().as_millis(),
        "published checkpoint"
    );
    Ok(())
}

const L0_FAN_IN: usize = 4;
const FAN_IN: usize = 6;
const L0_COMPACT_ALL_CAP: usize = 16;
const L0_SIZE_MERGE_BYTES: u64 = 512 * 1024 * 1024;
const L0_IDLE_TRANSCODE_BYTES: u64 = 512 * 1024;
const IDLE_COMPACT_MS: i64 = 3_000;
const IDLE_POLL: Duration = Duration::from_millis(500);

fn eligible(s: &Segment, level: u8, late: bool) -> bool {
    s.local() && s.part.level == level && s.part.late == late && s.part.count < 1_000_000_000
}
fn should_compact_l0(
    count: usize,
    total: u64,
    first: &Segment,
    compact_l0: bool,
    allow_zstd: bool,
) -> bool {
    count >= L0_FAN_IN
        || (count >= 2 && total >= L0_SIZE_MERGE_BYTES)
        || (compact_l0
            && (count >= 2
                || (allow_zstd
                    && count == 1
                    && !first.is_zstd()
                    && first.part.size >= L0_IDLE_TRANSCODE_BYTES)))
}

pub(super) fn backlog_for(core: &Core, state: &super::view::Published) -> (u64, u64) {
    let (parts, now, allow_zstd) = (
        &state.segments,
        super::now_ms(),
        core.config.segment_compression.use_zstd(1),
    );
    let compact_l0 = core.compact_l0_epoch.load(Acquire) > core.compact_l0_done.load(Acquire);
    let (mut oldest, mut bytes) = (now, 0u64);
    for late in [false, true] {
        let l0s: Vec<_> = parts.iter().filter(|s| eligible(s, 0, late)).collect();
        let total: u64 = l0s.iter().map(|s| s.part.size).sum();
        if let Some(first) = l0s.first()
            && should_compact_l0(l0s.len(), total, first, compact_l0, allow_zstd)
        {
            bytes += total;
            oldest = oldest.min(l0s.iter().map(|s| s.created_ms).max().unwrap_or(now));
        }
        for level in 1..4 {
            let (mut count, mut size, mut created) = (0, 0, 0);
            for s in parts.iter().filter(|s| eligible(s, level, late)) {
                (count, size, created) = (count + 1, size + s.part.size, created.max(s.created_ms));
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
    next_group_with(parts, false, false)
}

pub(super) fn next_group_for(
    core: &Core,
    state: &super::view::Published,
) -> Option<Vec<Arc<Segment>>> {
    let (has_frozen, epoch, done, last_write) = (
        !state.frozen.is_empty(),
        core.compact_l0_epoch.load(Acquire),
        core.compact_l0_done.load(Acquire),
        core.stats.last_write_ms.load(Relaxed),
    );
    let idle = last_write > 0 && super::now_ms().saturating_sub(last_write) >= IDLE_COMPACT_MS;
    let group = next_group_with(
        &state.segments,
        !has_frozen && (epoch > done || idle),
        core.config.segment_compression.use_zstd(1),
    );
    if group.is_none() && !has_frozen && epoch > done {
        core.compact_l0_done.fetch_max(epoch, Release);
    }
    group
}

fn next_group_with(
    parts: &[Arc<Segment>],
    compact_l0: bool,
    allow_zstd: bool,
) -> Option<Vec<Arc<Segment>>> {
    let cap = if compact_l0 {
        L0_COMPACT_ALL_CAP
    } else {
        FAN_IN
    };
    for late in [false, true] {
        let g: Vec<_> = parts
            .iter()
            .filter(|s| eligible(s, 0, late))
            .take(cap)
            .cloned()
            .collect();
        if let Some(first) = g.first()
            && should_compact_l0(
                g.len(),
                g.iter().map(|s| s.part.size).sum(),
                first,
                compact_l0,
                allow_zstd,
            )
        {
            return Some(g);
        }
    }
    for level in 1..4 {
        for late in [false, true] {
            let g: Vec<_> = parts
                .iter()
                .filter(|s| eligible(s, level, late))
                .take(FAN_IN)
                .cloned()
                .collect();
            if g.len() == FAN_IN {
                return Some(g);
            }
        }
    }
    None
}

pub(super) fn compactions(core: Arc<Core>, rx: Receiver<()>) {
    loop {
        while !core.stopping.load(Relaxed) {
            let Some(group) = next_group_for(&core, &core.view.read()) else {
                break;
            };
            if let Err(e) = compact(&core, &group, 0) {
                core.fail(e.context("compaction failed"));
                return;
            }
        }
        if core.stopping.load(Relaxed)
            || matches!(
                rx.recv_timeout(IDLE_POLL),
                Err(RecvTimeoutError::Disconnected)
            )
        {
            return;
        }
    }
}

pub(super) fn compact(core: &Core, group: &[Arc<Segment>], rate: usize) -> Result<()> {
    let (start, dir, level) = (
        Instant::now(),
        &core.config.data_dir,
        group[0].part.level + 1,
    );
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
    let merged = segment::merge(
        dir,
        file,
        group,
        level,
        i64::MIN,
        Some(&core.catalog),
        rate,
        core.config.segment_compression.use_zstd(level),
    )?;
    let count = merged.part.count;
    let old = |name: &str| group.iter().any(|p| p.part.file == name);
    {
        let mut manifest = core.manifest.lock();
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
    group
        .iter()
        .for_each(|p| checkpoint::remove(dir, &p.part.file));
    core.stats.merges.fetch_add(1, Relaxed);
    tracing::info!(
        level,
        points = count,
        elapsed_ms = start.elapsed().as_millis(),
        "merged segments"
    );
    Ok(())
}

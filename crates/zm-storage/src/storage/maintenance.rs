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

// The checkpoint worker advances its own compact summary in order.
// Freezing a head never copies a dense O(N) Last table on the commit thread.
pub(super) fn checkpoints(
    core: Arc<Core>,
    rx: Receiver<Seal>,
    merge: Sender<()>,
    mut latest: LatestSummary,
) {
    while let Ok(task) = rx.recv() {
        if let Err(error) = checkpoint_one(&core, task, &mut latest) {
            core.fail(error.context("checkpoint failed"));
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
    let start = Instant::now();
    let n = task.number;
    let dir = &core.config.data_dir;
    let head = task.head.read();
    let mut parts = vec![];
    latest.resize(task.series);
    let use_zstd = core.config.segment_compression.use_zstd(0);
    if head.len() != head.late {
        parts.push(segment::seal(
            dir,
            format!("part-{n:016x}-0.zms"),
            &head,
            false,
            latest,
            Some(&core.catalog),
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
            Some(&core.catalog),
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
    if task.explicit {
        core.compact_l0_epoch.fetch_add(1, Release);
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

fn l0_compact_group(
    parts: &[Arc<Segment>],
    late: bool,
    compact_l0: bool,
    allow_zstd: bool,
) -> Option<Vec<Arc<Segment>>> {
    let cap = if compact_l0 {
        L0_COMPACT_ALL_CAP
    } else {
        FAN_IN
    };
    let group: Vec<_> = parts
        .iter()
        .filter(|s| eligible(s, 0, late))
        .take(cap)
        .cloned()
        .collect();
    if group.is_empty() {
        return None;
    }
    let total_size: u64 = group.iter().map(|s| s.part.size).sum();
    if group.len() >= L0_FAN_IN || (group.len() >= 2 && total_size >= L0_SIZE_MERGE_BYTES) {
        return Some(group);
    }
    if compact_l0 {
        if group.len() >= 2 {
            return Some(group);
        }
        if allow_zstd
            && group.len() == 1
            && !group[0].is_zstd()
            && group[0].part.size >= L0_IDLE_TRANSCODE_BYTES
        {
            return Some(group);
        }
    }
    None
}

/// Include in-flight groups until the manifest transaction actually commits.
/// Matches `next_group_for` so `status/tsdb` reflects pending Zstd compaction.
pub(super) fn backlog_for(core: &Core, state: &super::view::Published) -> (u64, u64) {
    let parts = &state.segments;
    let now = super::now_ms();
    let compact_l0 = core.compact_l0_epoch.load(Acquire) > core.compact_l0_done.load(Acquire);
    let allow_zstd = core.config.segment_compression.use_zstd(1);
    let mut oldest = now;
    let mut bytes = 0u64;

    for late in [false, true] {
        let l0s: Vec<_> = parts.iter().filter(|s| eligible(s, 0, late)).collect();
        let total: u64 = l0s.iter().map(|s| s.part.size).sum();
        let should = l0s.len() >= L0_FAN_IN
            || (l0s.len() >= 2 && total >= L0_SIZE_MERGE_BYTES)
            || (compact_l0
                && (l0s.len() >= 2
                    || (allow_zstd
                        && l0s.len() == 1
                        && !l0s[0].is_zstd()
                        && l0s[0].part.size >= L0_IDLE_TRANSCODE_BYTES)));
        if should {
            bytes += total;
            if let Some(created) = l0s.iter().map(|s| s.created_ms).max() {
                oldest = oldest.min(created);
            }
        }
    }

    for level in 1..4 {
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
    next_group_with(parts, false, false)
}

pub(super) fn next_group_for(
    core: &Core,
    state: &super::view::Published,
) -> Option<Vec<Arc<Segment>>> {
    let has_frozen = !state.frozen.is_empty();
    let epoch = core.compact_l0_epoch.load(Acquire);
    let done = core.compact_l0_done.load(Acquire);
    let last_write = core.stats.last_write_ms.load(Relaxed);
    let idle = last_write > 0 && super::now_ms().saturating_sub(last_write) >= IDLE_COMPACT_MS;
    // Wait for any in-flight checkpoint seal (`state.frozen`) to publish before firing
    // explicit or write-idle L0 compaction so all pending L0 segments merge together into
    // a single clustered Zstd L1 segment instead of being transcoded one by one.
    let compact_l0 = !has_frozen && (epoch > done || idle);
    let allow_zstd = core.config.segment_compression.use_zstd(1);
    let group = next_group_with(&state.segments, compact_l0, allow_zstd);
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
    for late in [false, true] {
        if let Some(group) = l0_compact_group(parts, late, compact_l0, allow_zstd) {
            return Some(group);
        }
    }
    for level in 1..4 {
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
    loop {
        if core.stopping.load(Relaxed) {
            return;
        }
        loop {
            if core.stopping.load(Relaxed) {
                return;
            }
            let Some(group) = next_group_for(&core, &core.view.read()) else {
                break;
            };
            if let Err(error) = compact(&core, &group, 0) {
                core.fail(error.context("compaction failed"));
                return;
            }
        }
        match rx.recv_timeout(IDLE_POLL) {
            Ok(()) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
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
    let merged = segment::merge(
        dir,
        file,
        group,
        level,
        i64::MIN,
        Some(&core.catalog),
        rate,
        use_zstd,
    )?;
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

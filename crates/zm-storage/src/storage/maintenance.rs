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
const LATE_MERGE_CAP: usize = 12;
const MAX_SEGMENT_COUNT: u64 = 1_000_000_000;
const L0_SIZE_MERGE_BYTES: u64 = 512 * 1024 * 1024;
const L0_IDLE_TRANSCODE_BYTES: u64 = 512 * 1024;
const IDLE_COMPACT_MS: i64 = 3_000;
const L0_MAX_AGE_MS: i64 = 30_000;
const IDLE_POLL: Duration = Duration::from_millis(500);

fn eligible(s: &Segment, level: u8, late: bool) -> bool {
    s.local() && s.part.level == level && s.part.late == late && s.part.count < MAX_SEGMENT_COUNT
}
fn can_overlap_merge(s: &Segment, allow_l0: bool, allow_age: bool, now_ms: i64) -> bool {
    s.local()
        && s.part.count > 0
        && s.part.count < MAX_SEGMENT_COUNT
        && (s.part.level >= 1
            || allow_l0
            || (allow_age && now_ms.saturating_sub(s.created_ms) >= L0_MAX_AGE_MS))
}
fn late_overlap_group(
    parts: &[Arc<Segment>],
    compact_l0: bool,
    allow_age: bool,
    now_ms: i64,
) -> Option<Vec<Arc<Segment>>> {
    let cap = if compact_l0 {
        L0_COMPACT_ALL_CAP
    } else {
        LATE_MERGE_CAP
    };
    for ls in parts
        .iter()
        .filter(|s| s.part.late && can_overlap_merge(s, compact_l0, allow_age, now_ms))
    {
        let mut normals: Vec<&Arc<Segment>> = parts
            .iter()
            .filter(|ns| {
                !ns.part.late
                    && can_overlap_merge(ns, compact_l0, allow_age, now_ms)
                    && ns.part.min <= ls.part.max
                    && ns.part.max >= ls.part.min
                    && ns.part.count.saturating_add(ls.part.count) < MAX_SEGMENT_COUNT
            })
            .collect();
        if normals.is_empty() {
            continue;
        }
        normals.sort_unstable_by(|a, b| {
            a.part
                .min
                .cmp(&b.part.min)
                .then_with(|| a.part.file.cmp(&b.part.file))
        });
        let mut group = Vec::with_capacity(cap.min(normals.len() + 2));
        let mut total_count = normals[0].part.count + ls.part.count;
        let (mut min_ts, mut max_ts) = (
            normals[0].part.min.min(ls.part.min),
            normals[0].part.max.max(ls.part.max),
        );
        group.push(normals[0].clone());
        group.push(ls.clone());
        for ns in &normals[1..] {
            if group.len() >= cap {
                break;
            }
            if total_count.saturating_add(ns.part.count) < MAX_SEGMENT_COUNT {
                total_count += ns.part.count;
                min_ts = min_ts.min(ns.part.min);
                max_ts = max_ts.max(ns.part.max);
                group.push((*ns).clone());
            }
        }
        for other_ls in parts.iter().filter(|s| {
            s.part.late
                && s.part.file != ls.part.file
                && can_overlap_merge(s, compact_l0, allow_age, now_ms)
                && s.part.min <= max_ts
                && s.part.max >= min_ts
        }) {
            if group.len() >= cap {
                break;
            }
            if total_count.saturating_add(other_ls.part.count) < MAX_SEGMENT_COUNT {
                total_count += other_ls.part.count;
                group.push(other_ls.clone());
            }
        }
        return Some(group);
    }
    None
}
fn should_compact_l0(
    count: usize,
    total: u64,
    first: &Segment,
    compact_l0: bool,
    allow_age: bool,
    oldest_age_ms: i64,
    allow_zstd: bool,
) -> bool {
    let eager = compact_l0 || (allow_age && oldest_age_ms >= L0_MAX_AGE_MS);
    count >= L0_FAN_IN
        || (count >= 2 && total >= L0_SIZE_MERGE_BYTES)
        || (eager
            && (count >= 2
                || (allow_zstd
                    && count == 1
                    && !first.is_zstd()
                    && first.part.size >= L0_IDLE_TRANSCODE_BYTES)))
}

pub(super) fn backlog_for(core: &Core, state: &super::view::Published) -> (u64, u64) {
    backlog_for_at(core, state, super::now_ms())
}

fn backlog_for_at(core: &Core, state: &super::view::Published, now: i64) -> (u64, u64) {
    let (parts, allow_zstd) = (&state.segments, core.config.segment_compression.use_zstd(1));
    let has_frozen = !state.frozen.is_empty();
    let last_write = core.stats.last_write_ms.load(Relaxed);
    let idle = last_write > 0 && now.saturating_sub(last_write) >= IDLE_COMPACT_MS;
    let compact_l0 = core.compact_l0_epoch.load(Acquire) > core.compact_l0_done.load(Acquire)
        || (!has_frozen && idle);
    let allow_age = !has_frozen;
    let (mut oldest, mut bytes) = (now, 0u64);
    for late in [false, true] {
        let l0s: Vec<_> = parts.iter().filter(|s| eligible(s, 0, late)).collect();
        let total: u64 = l0s.iter().map(|s| s.part.size).sum();
        if let Some(first) = l0s.first() {
            let oldest_created = l0s.iter().map(|s| s.created_ms).min().unwrap_or(now);
            let oldest_age = now.saturating_sub(oldest_created);
            if should_compact_l0(
                l0s.len(),
                total,
                first,
                compact_l0,
                allow_age,
                oldest_age,
                allow_zstd,
            ) {
                bytes += total;
                oldest = oldest.min(l0s.iter().map(|s| s.created_ms).max().unwrap_or(now));
            }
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
    if bytes == 0
        && let Some(ov) = late_overlap_group(parts, compact_l0, allow_age, now)
    {
        bytes += ov.iter().map(|s| s.part.size).sum::<u64>();
        oldest = oldest.min(ov.iter().map(|s| s.created_ms).max().unwrap_or(now));
    }
    (bytes, now.saturating_sub(oldest) as u64)
}

pub(super) fn next_group(parts: &[Arc<Segment>]) -> Option<Vec<Arc<Segment>>> {
    next_group_with(parts, false, false, 0, false)
}

pub(super) fn next_group_for(
    core: &Core,
    state: &super::view::Published,
) -> Option<Vec<Arc<Segment>>> {
    next_group_for_at(core, state, super::now_ms())
}

fn next_group_for_at(
    core: &Core,
    state: &super::view::Published,
    now: i64,
) -> Option<Vec<Arc<Segment>>> {
    let (has_frozen, epoch, done, last_write) = (
        !state.frozen.is_empty(),
        core.compact_l0_epoch.load(Acquire),
        core.compact_l0_done.load(Acquire),
        core.stats.last_write_ms.load(Relaxed),
    );
    let idle = last_write > 0 && now.saturating_sub(last_write) >= IDLE_COMPACT_MS;
    let group = next_group_with(
        &state.segments,
        !has_frozen && (epoch > done || idle),
        !has_frozen,
        now,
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
    allow_age: bool,
    now_ms: i64,
    allow_zstd: bool,
) -> Option<Vec<Arc<Segment>>> {
    for late in [false, true] {
        let Some(oldest_created) = parts
            .iter()
            .filter(|s| eligible(s, 0, late))
            .map(|s| s.created_ms)
            .min()
        else {
            continue;
        };
        let oldest_age = now_ms.saturating_sub(oldest_created);
        let eager = compact_l0 || (allow_age && oldest_age >= L0_MAX_AGE_MS);
        let cap = if eager { L0_COMPACT_ALL_CAP } else { FAN_IN };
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
                allow_age,
                oldest_age,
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
    late_overlap_group(parts, compact_l0, allow_age, now_ms)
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
    let (start, dir) = (Instant::now(), &core.config.data_dir);
    let late = group.iter().all(|s| s.part.late);
    let level = group
        .iter()
        .map(|s| s.part.level)
        .max()
        .unwrap_or(0)
        .saturating_add(1)
        .min(4);
    let first = group[0]
        .part
        .file
        .trim_end_matches(".zms")
        .split('-')
        .nth(1)
        .context("invalid segment filename")?;
    let mut file = format!("part-{first}-{:x}-{level:x}.zms", u8::from(late));
    if group.iter().any(|s| s.part.file == file) || dir.join(&file).exists() {
        let mut salt = core.stats.merges.load(Relaxed).wrapping_add(1);
        loop {
            let cand = format!("part-{first}-{:x}-{level:x}-{salt:x}.zms", u8::from(late));
            if !group.iter().any(|s| s.part.file == cand) && !dir.join(&cand).exists() {
                file = cand;
                break;
            }
            salt = salt.wrapping_add(1);
        }
    }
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
    for p in group {
        core.blocks.evict_segment(p.cache_id);
        checkpoint::remove(dir, &p.part.file);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{Config, SegmentCompression},
        model::SampleRef,
        storage::Database,
    };

    fn make_l0_segment(
        dir: &std::path::Path,
        name: &str,
        late: bool,
        series: u32,
        points: i64,
        zstd: bool,
    ) -> Arc<Segment> {
        let mut head = Head::new();
        let mut latest = LatestSummary::default();
        latest.resize(series as usize);
        let base_ts = 1_700_000_000_000i64;
        for s in 0..series {
            for p in 0..points {
                let ts = base_ts + p * 15_000;
                let v =
                    ((s.wrapping_mul(2654435761) ^ (p as u32).wrapping_mul(40503)) & 0x7fff) as f64;
                head.append(s, SampleRef::float(ts, v), late);
            }
        }
        segment::seal(dir, name.into(), &head, late, &mut latest, None, 0, zstd).unwrap()
    }

    #[test]
    fn continuous_writes_trigger_age_based_l0_compaction_only_at_max_age() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().into(),
            segment_compression: SegmentCompression::Auto,
            expected_series: 64,
            ..Default::default()
        };
        let db = Database::open(cfg).unwrap();
        let core = &db.inner.core;

        let s1 = make_l0_segment(
            dir.path(),
            "part-0000000000000001-0.zms",
            false,
            8,
            4,
            false,
        );
        let s2 = make_l0_segment(
            dir.path(),
            "part-0000000000000002-0.zms",
            false,
            8,
            4,
            false,
        );
        let oldest_created = s1.created_ms.min(s2.created_ms);
        let mut state = core.view.read().clone();
        state.segments = vec![s1, s2];

        // Continuous writes: last_write_ms == now at every check.
        let before = oldest_created + L0_MAX_AGE_MS - 1;
        core.stats.last_write_ms.store(before, Relaxed);
        assert!(next_group_for_at(core, &state, before).is_none());
        assert_eq!(backlog_for_at(core, &state, before).0, 0);

        let at_age = oldest_created + L0_MAX_AGE_MS;
        core.stats.last_write_ms.store(at_age, Relaxed);
        let grp = next_group_for_at(core, &state, at_age).expect("aged L0 pair must compact");
        assert_eq!(grp.len(), 2);
        let (pending_bytes, _) = backlog_for_at(core, &state, at_age);
        assert_eq!(
            pending_bytes,
            state.segments.iter().map(|s| s.part.size).sum::<u64>()
        );

        // Frozen head suppresses age-based compaction until sealing finishes.
        let mut with_frozen = state.clone();
        with_frozen
            .frozen
            .push((99, Arc::new(RwLock::new(Head::new()))));
        assert!(next_group_for_at(core, &with_frozen, at_age + 60_000).is_none());
        assert_eq!(backlog_for_at(core, &with_frozen, at_age + 60_000).0, 0);
    }

    #[test]
    fn continuous_writes_age_based_single_l0_zstd_transcode_respects_size_and_late_lane() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().into(),
            segment_compression: SegmentCompression::Auto,
            expected_series: 2048,
            ..Default::default()
        };
        let db = Database::open(cfg).unwrap();
        let core = &db.inner.core;

        // Small single LZ4 L0 (< L0_IDLE_TRANSCODE_BYTES) never triggers even when aged.
        let small = make_l0_segment(
            dir.path(),
            "part-0000000000000001-0.zms",
            false,
            8,
            4,
            false,
        );
        assert!(small.part.size < L0_IDLE_TRANSCODE_BYTES);
        let mut state = core.view.read().clone();
        state.segments = vec![small.clone()];
        let far = small.created_ms + L0_MAX_AGE_MS * 3;
        core.stats.last_write_ms.store(far, Relaxed);
        assert!(next_group_for_at(core, &state, far).is_none());
        assert_eq!(backlog_for_at(core, &state, far).0, 0);

        // Large single LZ4 L0 (>= L0_IDLE_TRANSCODE_BYTES) in late=true lane triggers at L0_MAX_AGE_MS.
        let large = make_l0_segment(
            dir.path(),
            "part-0000000000000002-1.zms",
            true,
            1024,
            256,
            false,
        );
        assert!(
            large.part.size >= L0_IDLE_TRANSCODE_BYTES,
            "size={}",
            large.part.size
        );
        assert!(!large.is_zstd());
        state.segments = vec![large.clone()];

        let before = large.created_ms + L0_MAX_AGE_MS - 1;
        core.stats.last_write_ms.store(before, Relaxed);
        assert!(next_group_for_at(core, &state, before).is_none());

        let at_age = large.created_ms + L0_MAX_AGE_MS;
        core.stats.last_write_ms.store(at_age, Relaxed);
        let grp = next_group_for_at(core, &state, at_age)
            .expect("aged large LZ4 L0 segment must transcode under continuous writes");
        assert_eq!(grp.len(), 1);
        assert!(grp[0].part.late);
        assert_eq!(backlog_for_at(core, &state, at_age).0, large.part.size);
    }
}

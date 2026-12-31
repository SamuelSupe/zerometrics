//! A read-only preview of one soon-to-close object window. The replicated
//! maintenance command is still the only place that can publish its result.
use super::*;
use std::sync::Weak;
use tokio::sync::Semaphore;

const PREVIEW_MS: i64 = 30_000;

/// An object preview cannot read a mutable or in-flight head. Give the
/// local raw files a head start, without moving the replicated cutoff.
pub(in crate::storage) fn preview_seal_end(s: &Snapshot) -> Option<i64> {
    if s.state.limit == 0 {
        return None;
    }
    let at = s
        .now
        .saturating_sub(s.config().backfill_window.as_millis() as i64);
    s.core
        .tiers
        .policies
        .iter()
        .filter(|p| p.tier.storage.remote())
        .filter_map(|p| {
            let end = p.next(at);
            (end >= p.first_end && s.state.head_min < end && end.saturating_sub(at) <= PREVIEW_MS)
                .then_some(end)
        })
        .min()
}

pub(in crate::storage::rollup) struct Task {
    policy: String,
    end: i64,
    expires_at: i64,
    retained_from: i64,
    metadata: Weak<BTreeMap<String, model::Metadata>>,
    inputs: Vec<u64>,
    worker: thread::JoinHandle<Result<Draft>>,
}

struct Draft {
    dir: PathBuf,
    parts: Vec<Part>,
    hash: [u8; 32],
}
impl Drop for Draft {
    fn drop(&mut self) {
        for part in &self.parts {
            checkpoint::remove(&self.dir, &part.file);
        }
    }
}

impl Task {
    pub(in crate::storage) fn finished(&self) -> bool {
        self.worker.is_finished()
    }

    fn matches(&self, s: &Snapshot) -> bool {
        // Include possible counter predecessors and the Delta boundary.
        // Newer segments cannot change a sample before this exclusive end.
        self.retained_from == s.state.retained_from
            && self.metadata.as_ptr() == Arc::as_ptr(&s.state.metadata)
            && self.inputs.iter().copied().eq(s
                .state
                .segments
                .iter()
                .filter(|seg| seg.part.min < self.end)
                .map(|segment| segment.input_id))
    }
}

pub(in crate::storage) fn prepare(core: &Arc<Core>, now: i64, slots: &Arc<Semaphore>, rate: usize) {
    let policies = &core.tiers.policies;
    if !policies.iter().any(|p| p.tier.storage.remote()) {
        return;
    }
    let mut s = core.snapshot();
    let mut pending = core.tiers.preparing.lock();
    if let Some(active) = pending.as_ref() {
        if !active.worker.is_finished()
            // The next maintenance proposal can itself be delayed by a
            // barrier. Keep the valid draft until publication or expiry.
            || (now <= active.expires_at
                && !s.state.rollups[&active.policy].contains_key(&active.end)
                && active.end <= s.pending_min()
                && active.matches(&s))
        {
            return;
        }
        pending.take();
    }
    let Ok(permit) = slots.clone().try_acquire_owned() else {
        return;
    };
    let safe = s.pending_min();
    let next = policies
        .iter()
        .enumerate()
        .filter(|(_, p)| p.tier.storage.remote())
        .filter_map(|(i, p)| {
            s.now = now;
            let closed = through(&s, p);
            s.now = now.saturating_add(p.step.min(PREVIEW_MS));
            let end = backlog(&s, p).0?;
            (end > closed && end <= safe).then_some((end, i))
        })
        .min();
    let Some((end, i)) = next else { return };
    let retained_from = s.state.retained_from;
    let metadata = Arc::downgrade(&s.state.metadata);
    let inputs = s
        .state
        .segments
        .iter()
        .filter(|seg| seg.part.min < end)
        .map(|segment| segment.input_id)
        .collect();
    let policy = policies[i].tier.name.clone();
    sealed_only(&mut s);
    let worker = thread::Builder::new()
        .name("zm-rollup".into())
        .spawn(move || {
            let _permit = permit;
            let p = &s.core.tiers.policies[i];
            let mut batch = materialize(&s, p, end, 1, Some(rate))?;
            let mut draft = Draft {
                dir: s.config().data_dir.clone(),
                parts: batch.pop().unwrap(),
                hash: [0; 32],
            };
            draft.hash = crate::storage::object::source_hash(&draft.dir, &draft.parts)?;
            Ok(draft)
        });
    if let Ok(worker) = worker {
        *pending = Some(Task {
            policy,
            end,
            expires_at: end.saturating_add(policies[i].keep),
            retained_from,
            metadata,
            inputs,
            worker,
        });
    }
}

pub(in crate::storage) fn stop(core: &Core) {
    // Do not leave a writer in a directory that can be retired or reused.
    if let Some(task) = core.tiers.preparing.lock().take() {
        let _ = task.worker.join();
    }
}

pub(super) fn take(s: &Snapshot, name: &str, end: i64) -> Option<(Vec<Part>, [u8; 32])> {
    let task = s
        .core
        .tiers
        .preparing
        .lock()
        .take_if(|t| t.end == end && t.policy == name && t.worker.is_finished())?;
    if !task.matches(s) {
        return None;
    }
    let mut draft = task.worker.join().ok()?.ok()?;
    Some((std::mem::take(&mut draft.parts), draft.hash))
}

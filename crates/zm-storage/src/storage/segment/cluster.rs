//! General-purpose segment-local series clustering by `(__name__, low-card label order, SeriesId)`.
//!
//! Zero query specialization or hardcoded label names: per-segment label cardinalities
//! are estimated from an evenly-spaced sample of active series in the segment, ranking
//! low-cardinality labels ahead of high-cardinality labels so queries filtering on metric
//! and low-cardinality dimensions touch contiguous physical pages.
use crate::{
    catalog::Catalog,
    model::{self, SeriesId},
};
use hashbrown::{HashMap, HashSet};
use parking_lot::RwLock;
use rayon::prelude::*;
use xxhash_rust::xxh3::xxh3_64;

const SAMPLE_CAP: usize = 16_384;
const CARD_CAP: usize = 512;
const PARALLEL_THRESHOLD: usize = 2048;
const LOCK_CHUNK: usize = 8192;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ClusterKey {
    metric_hash: u64,
    slots: [u64; 4],
    id: SeriesId,
}

#[inline]
fn build_key(
    cat: &Catalog,
    id: SeriesId,
    ranks: &HashMap<Vec<u8>, u16>,
    key_buf: &mut Vec<u8>,
) -> ClusterKey {
    key_buf.clear();
    cat.key_into(id, key_buf);
    let mut metric_hash = 0u64;
    let mut top = [(u16::MAX, 0u32); 4];
    for (k, v) in model::label_bytes(key_buf) {
        if k == model::NAME.as_bytes() {
            metric_hash = xxh3_64(v);
            continue;
        }
        let rank = ranks.get(k).copied().unwrap_or(u16::MAX - 1);
        if rank < top[3].0 {
            let vh = xxh3_64(v) as u32;
            let mut pos = 3;
            while pos > 0 && rank < top[pos - 1].0 {
                top[pos] = top[pos - 1];
                pos -= 1;
            }
            top[pos] = (rank, vh);
        }
    }
    ClusterKey {
        metric_hash,
        slots: [
            ((top[0].0 as u64) << 32) | top[0].1 as u64,
            ((top[1].0 as u64) << 32) | top[1].1 as u64,
            ((top[2].0 as u64) << 32) | top[2].1 as u64,
            ((top[3].0 as u64) << 32) | top[3].1 as u64,
        ],
        id,
    }
}

/// Estimate per-label-name cardinality from an evenly spaced sample (or all IDs when small).
fn estimate_ranks(cat: &Catalog, ids: &[SeriesId]) -> HashMap<Vec<u8>, u16> {
    let step = (ids.len() / SAMPLE_CAP).max(1);
    let mut label_cards: HashMap<Vec<u8>, HashSet<u64>> = HashMap::new();
    let mut key_buf = Vec::with_capacity(256);
    for &id in ids.iter().step_by(step) {
        key_buf.clear();
        cat.key_into(id, &mut key_buf);
        for (k, v) in model::label_bytes(&key_buf) {
            if k == model::NAME.as_bytes() {
                continue;
            }
            if let Some(seen) = label_cards.get_mut(k) {
                if seen.len() < CARD_CAP {
                    seen.insert(xxh3_64(v));
                }
            } else {
                let mut seen = HashSet::with_capacity(16);
                seen.insert(xxh3_64(v));
                label_cards.insert(k.to_vec(), seen);
            }
        }
    }

    let mut ranked: Vec<(usize, Vec<u8>)> = label_cards
        .into_iter()
        .map(|(name, seen)| (seen.len(), name))
        .collect();
    ranked.sort_unstable();
    let mut ranks: HashMap<Vec<u8>, u16> = HashMap::with_capacity(ranked.len());
    for (idx, (_, name)) in ranked.into_iter().enumerate() {
        let rank = idx.min(u16::MAX as usize - 2) as u16;
        ranks.insert(name, rank);
    }
    ranks
}

fn finish_sort(mut keys: Vec<ClusterKey>, ids: &mut [SeriesId]) {
    if keys.len() >= PARALLEL_THRESHOLD {
        keys.par_sort_unstable();
    } else {
        keys.sort_unstable();
    }
    for (dst, key) in ids.iter_mut().zip(keys) {
        *dst = key.id;
    }
}

/// Reorder `ids` in-place into cluster order `(__name__, low-card label values, SeriesId)`,
/// releasing `cat_lock` between short extraction chunks and sorting completely outside the lock
/// so concurrent new-series registration never stalls behind compaction or sealing.
pub(super) fn sort_by_cluster_locked(cat_lock: &RwLock<Catalog>, ids: &mut [SeriesId]) {
    if ids.len() <= 1 {
        return;
    }
    let ranks = {
        let cat = cat_lock.read();
        estimate_ranks(&cat, ids)
    };
    let mut keys = Vec::with_capacity(ids.len());
    let mut key_buf = Vec::with_capacity(256);
    // Extract keys sequentially per chunk under `cat_lock.read()` (never invoking Rayon
    // while holding a contended RwLock, preventing work-stealing self-deadlock under a
    // waiting writer) and release the lock between chunks so series registration stays low-latency.
    for chunk in ids.chunks(LOCK_CHUNK) {
        let cat = cat_lock.read();
        for &id in chunk {
            keys.push(build_key(&cat, id, &ranks, &mut key_buf));
        }
    }
    finish_sort(keys, ids);
}

/// Reorder `ids` in-place into cluster order `(__name__, low-card label values, SeriesId)`.
#[cfg(test)]
pub(super) fn sort_by_cluster(cat: &Catalog, ids: &mut [SeriesId]) {
    if ids.len() <= 1 {
        return;
    }
    let ranks = estimate_ranks(cat, ids);
    let mut key_buf = Vec::with_capacity(256);
    let keys: Vec<ClusterKey> = if ids.len() >= PARALLEL_THRESHOLD {
        ids.par_iter()
            .map_init(
                || Vec::with_capacity(256),
                |buf, &id| build_key(cat, id, &ranks, buf),
            )
            .collect()
    } else {
        ids.iter()
            .map(|&id| build_key(cat, id, &ranks, &mut key_buf))
            .collect()
    };
    finish_sort(keys, ids);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{NAME, encode_key, fingerprint};

    #[test]
    fn clusters_interleaved_metrics_and_low_card_labels_contiguously() {
        let mut cat = Catalog::with_capacity(2048);
        let mut key = Vec::new();
        // Register interleaved series across 2 metrics, 2 services (low-card),
        // 2 pools (low-card), and 500 unique job_ids (high-card).
        for i in 0..1000u32 {
            let metric = if i % 2 == 0 {
                "edge_requests_total"
            } else {
                "ephemeral_jobs_total"
            };
            let svc = if (i / 2) % 2 == 0 { "api" } else { "web" };
            let pool = if (i / 4) % 2 == 0 { "p0" } else { "p1" };
            let job = format!("job-{i:06}");
            key.clear();
            encode_key(
                &mut [
                    (NAME, metric),
                    ("job_id", &job),
                    ("service", svc),
                    ("worker_pool", pool),
                ],
                &mut key,
            )
            .unwrap();
            cat.insert(fingerprint(&key), &key).unwrap();
        }
        let mut ids: Vec<u32> = (0..1000).collect();
        sort_by_cluster(&cat, &mut ids);

        // Count transitions of `(metric, service, worker_pool)`:
        // With 2*2*2 = 8 distinct clusters, there must be exactly 7 transitions!
        let mut transitions = 0usize;
        let cluster_tag = |id: u32| -> (String, String, String) {
            (
                cat.label(id, NAME).to_owned(),
                cat.label(id, "service").to_owned(),
                cat.label(id, "worker_pool").to_owned(),
            )
        };
        let mut prev = cluster_tag(ids[0]);
        for &id in &ids[1..] {
            let cur = cluster_tag(id);
            if cur != prev {
                transitions += 1;
                prev = cur;
            }
        }
        assert_eq!(transitions, 7, "expected 8 perfectly contiguous clusters");
    }
}

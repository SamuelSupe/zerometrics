//! General-purpose segment-local series clustering by `(__name__, low-card label order, SeriesId)`.
//!
//! Zero query specialization or hardcoded label names: per-segment label cardinalities
//! and run-length transition rates are estimated from an evenly-spaced sample of active
//! series, ranking low/medium-cardinality hierarchical labels ahead of rapidly-cycling
//! leaf dimensions and high-cardinality labels across up to 12 label slots so queries
//! filtering on metric + any selective dimension touch contiguous physical pages.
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
const LOW_CARD_CUTOFF: usize = 256;
const PARALLEL_THRESHOLD: usize = 2048;
const LOCK_CHUNK: usize = 8192;
const CLUSTER_SLOTS: usize = 12;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ClusterKey {
    metric_hash: u64,
    // Each slot packs `(rank.min(254) << 24) | (val_hash & 0x00ff_ffff)`.
    // Unused slots stay `u32::MAX` so fewer labels sort deterministically after present ones.
    slots: [u32; CLUSTER_SLOTS],
    id: SeriesId,
}

#[inline]
fn build_key(
    cat: &Catalog,
    id: SeriesId,
    ranks: &HashMap<Vec<u8>, u8>,
    key_buf: &mut Vec<u8>,
) -> ClusterKey {
    key_buf.clear();
    cat.key_into(id, key_buf);
    let mut metric_hash = 0u64;
    let mut slots = [u32::MAX; CLUSTER_SLOTS];
    for (k, v) in model::label_bytes(key_buf) {
        if k == model::NAME.as_bytes() {
            metric_hash = xxh3_64(v);
            continue;
        }
        let Some(&rank) = ranks.get(k) else {
            // Skip constant (card <= 1) or unranked labels so they never waste a slot.
            continue;
        };
        let packed = ((rank as u32) << 24) | ((xxh3_64(v) as u32) & 0x00ff_ffff);
        if packed < slots[CLUSTER_SLOTS - 1] {
            let mut pos = CLUSTER_SLOTS - 1;
            while pos > 0 && packed < slots[pos - 1] {
                slots[pos] = slots[pos - 1];
                pos -= 1;
            }
            slots[pos] = packed;
        }
    }
    ClusterKey {
        metric_hash,
        slots,
        id,
    }
}

struct LabelSample {
    seen: HashSet<u64>,
    last_val: u64,
    presence: u32,
    transitions: u32,
}

/// Estimate per-label-name cardinality and transition rate from an evenly spaced sample
/// (or all IDs when small). Constant labels (`card <= 1`) are omitted so they never consume
/// one of the 12 clustering slots.
fn estimate_ranks(cat: &Catalog, ids: &[SeriesId]) -> HashMap<Vec<u8>, u8> {
    let step = (ids.len() / SAMPLE_CAP).max(1);
    let mut label_stats: HashMap<Vec<u8>, LabelSample> = HashMap::new();
    let mut key_buf = Vec::with_capacity(256);
    for &id in ids.iter().step_by(step) {
        key_buf.clear();
        cat.key_into(id, &mut key_buf);
        for (k, v) in model::label_bytes(&key_buf) {
            if k == model::NAME.as_bytes() {
                continue;
            }
            let vh = xxh3_64(v);
            if let Some(st) = label_stats.get_mut(k) {
                if st.seen.len() < CARD_CAP {
                    st.seen.insert(vh);
                }
                if vh != st.last_val {
                    st.transitions = st.transitions.saturating_add(1);
                    st.last_val = vh;
                }
                st.presence = st.presence.saturating_add(1);
            } else {
                let mut seen = HashSet::with_capacity(16);
                seen.insert(vh);
                label_stats.insert(
                    k.to_vec(),
                    LabelSample {
                        seen,
                        last_val: vh,
                        presence: 1,
                        transitions: 0,
                    },
                );
            }
        }
    }

    // Rank non-constant labels (`card >= 2`) by:
    //   1. Low/medium cardinality (`card <= 256`) ahead of high-cardinality (`card > 256`),
    //   2. Ascending value transition rate per occurrence (places slow-changing entity/target
    //      hierarchy dimensions ahead of rapidly-cycling inner dimensions, and equals
    //      `1 - 1/card` — strictly increasing in cardinality — under uniform/random arrival),
    //   3. Ascending cardinality, then bytewise label name tie-break.
    let mut ranked: Vec<(bool, u64, usize, Vec<u8>)> = label_stats
        .into_iter()
        .filter_map(|(name, st)| {
            let card = st.seen.len();
            if card <= 1 {
                return None;
            }
            let denom = u64::from(st.presence.saturating_sub(1).max(1));
            let rate_ppm = (u64::from(st.transitions) * 1_000_000) / denom;
            Some((card > LOW_CARD_CUTOFF, rate_ppm, card, name))
        })
        .collect();
    ranked.sort_unstable();
    let mut ranks: HashMap<Vec<u8>, u8> = HashMap::with_capacity(ranked.len());
    for (idx, (_, _, _, name)) in ranked.into_iter().enumerate() {
        let rank = idx.min(254) as u8;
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

    #[test]
    fn twelve_slot_transition_aware_clustering_keeps_entity_label_contiguous_ahead_of_cycling_buckets()
     {
        let mut cat = Catalog::with_capacity(8192);
        let mut key = Vec::new();
        // Simulate a 9-label histogram schema: constant `env`, target hierarchy
        // `(cluster, region, az, service)` (slow-changing), plus rapidly-cycling
        // `(method, status, le)` buckets. Previously top-4 pushed `service` out.
        let buckets = [
            "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "+Inf",
        ];
        let methods = ["GET", "POST", "PUT", "DELETE"];
        let statuses = ["200", "201", "400", "500"];
        for c in 0..2u32 {
            let cluster = format!("c{c}");
            let region = format!("r{c}");
            for az in 0..2u32 {
                let az_s = format!("az-{c}-{az}");
                for svc in 0..8u32 {
                    let service = format!("svc-{svc:02}");
                    for &method in &methods {
                        for &status in &statuses {
                            for &le in &buckets {
                                key.clear();
                                encode_key(
                                    &mut [
                                        (NAME, "http_request_duration_seconds_bucket"),
                                        ("env", "prod"),
                                        ("cluster", &cluster),
                                        ("region", &region),
                                        ("az", &az_s),
                                        ("service", &service),
                                        ("method", method),
                                        ("status", status),
                                        ("le", le),
                                    ],
                                    &mut key,
                                )
                                .unwrap();
                                cat.insert(fingerprint(&key), &key).unwrap();
                            }
                        }
                    }
                }
            }
        }
        let n = cat.len();
        let mut ids: Vec<u32> = (0..n as u32).collect();
        sort_by_cluster(&cat, &mut ids);

        // Count contiguous runs of `service="svc-03"` across the entire clustered segment.
        // Because `cluster`/`region`/`az` have 4 total `(c, az)` combinations and `service`
        // ranks ahead of cycling `(method, status, le)`, `svc-03` must appear in ONLY 4 runs
        // (1 per `(cluster, az)`), NOT fragmented across 4 * 4 * 10 = 160 runs!
        let mut runs = 0usize;
        let mut in_run = false;
        for &id in &ids {
            let hit = cat.label(id, "service") == "svc-03";
            if hit && !in_run {
                runs += 1;
            }
            in_run = hit;
        }
        assert!(
            runs <= 4,
            "expected service=\"svc-03\" in <= 4 contiguous runs, got {runs}"
        );
    }
}

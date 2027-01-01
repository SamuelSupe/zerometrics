//! General-purpose segment-local series clustering by `(__name__, low-card label order, SeriesId)`.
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
const HIGH_CHURN_RATE_PPM: u64 = 500_000;
const PARALLEL_THRESHOLD: usize = 2048;
const LOCK_CHUNK: usize = 8192;
/// 12 × 4 B slots + 8 B `metric_hash` + 4 B `id` (+ 4 B alignment) = 64 bytes (one cache line).
const CLUSTER_SLOTS: usize = 12;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ClusterKey {
    metric_hash: u64,
    slots: [u32; CLUSTER_SLOTS],
    id: SeriesId,
}
const _: () = assert!(std::mem::size_of::<ClusterKey>() == 64);

#[inline]
fn build_key(
    cat: &Catalog,
    id: SeriesId,
    ranks: &HashMap<Vec<u8>, u8>,
    key_buf: &mut Vec<u8>,
) -> ClusterKey {
    key_buf.clear();
    cat.key_into(id, key_buf);
    let (mut metric_hash, mut slots) = (0u64, [u32::MAX; CLUSTER_SLOTS]);
    for (k, v) in model::label_bytes(key_buf) {
        if k == model::NAME.as_bytes() {
            metric_hash = xxh3_64(v);
            continue;
        }
        let Some(&rank) = ranks.get(k) else { continue };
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

fn estimate_ranks(cat: &Catalog, ids: &[SeriesId]) -> HashMap<Vec<u8>, u8> {
    let step = (ids.len() / SAMPLE_CAP).max(1);
    let mut stats: HashMap<Vec<u8>, (HashSet<u64>, u64, u32, u32)> = HashMap::new();
    let mut key_buf = Vec::with_capacity(256);
    for &id in ids.iter().step_by(step) {
        key_buf.clear();
        cat.key_into(id, &mut key_buf);
        for (k, v) in model::label_bytes(&key_buf) {
            if k == model::NAME.as_bytes() {
                continue;
            }
            let vh = xxh3_64(v);
            if let Some((seen, last, pres, trans)) = stats.get_mut(k) {
                if seen.len() < CARD_CAP {
                    seen.insert(vh);
                }
                if vh != *last {
                    *trans = trans.saturating_add(1);
                    *last = vh;
                }
                *pres = pres.saturating_add(1);
            } else {
                let mut seen = HashSet::with_capacity(16);
                seen.insert(vh);
                stats.insert(k.to_vec(), (seen, vh, 1, 0));
            }
        }
    }
    let mut ranked: Vec<_> = stats
        .into_iter()
        .filter_map(|(name, (seen, _, pres, trans))| {
            let card = seen.len();
            (card > 1).then(|| {
                let rate =
                    (u64::from(trans) * 1_000_000) / u64::from(pres.saturating_sub(1).max(1));
                let high_churn = rate > HIGH_CHURN_RATE_PPM;
                (card > LOW_CARD_CUTOFF, high_churn, card, name)
            })
        })
        .collect();
    ranked.sort_unstable();
    ranked
        .into_iter()
        .enumerate()
        .map(|(i, (_, _, _, name))| (name, i.min(254) as u8))
        .collect()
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

pub(super) fn sort_by_cluster_locked(cat_lock: &RwLock<Catalog>, ids: &mut [SeriesId]) {
    if ids.len() <= 1 {
        return;
    }
    let ranks = estimate_ranks(&cat_lock.read(), ids);
    let (mut keys, mut key_buf) = (Vec::with_capacity(ids.len()), Vec::with_capacity(256));
    for chunk in ids.chunks(LOCK_CHUNK) {
        let cat = cat_lock.read();
        for &id in chunk {
            keys.push(build_key(&cat, id, &ranks, &mut key_buf));
        }
    }
    finish_sort(keys, ids);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{NAME, encode_key, fingerprint};

    fn sort_by_cluster(cat: &Catalog, ids: &mut [SeriesId]) {
        if ids.len() <= 1 {
            return;
        }
        let ranks = estimate_ranks(cat, ids);
        let keys: Vec<_> = if ids.len() >= PARALLEL_THRESHOLD {
            ids.par_iter()
                .map_init(
                    || Vec::with_capacity(256),
                    |b, &id| build_key(cat, id, &ranks, b),
                )
                .collect()
        } else {
            let mut b = Vec::with_capacity(256);
            ids.iter()
                .map(|&id| build_key(cat, id, &ranks, &mut b))
                .collect()
        };
        finish_sort(keys, ids);
    }

    #[test]
    fn clusters_interleaved_metrics_and_low_card_labels_contiguously() {
        let mut cat = Catalog::with_capacity(2048);
        let mut key = Vec::new();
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
        let cluster_tag = |id: u32| {
            (
                cat.label(id, NAME).to_owned(),
                cat.label(id, "service").to_owned(),
                cat.label(id, "worker_pool").to_owned(),
            )
        };
        let transitions = ids
            .windows(2)
            .filter(|w| cluster_tag(w[0]) != cluster_tag(w[1]))
            .count();
        assert_eq!(transitions, 7, "expected 8 perfectly contiguous clusters");
    }

    #[test]
    fn twelve_slot_transition_aware_clustering_keeps_entity_label_contiguous_ahead_of_cycling_buckets()
     {
        let mut cat = Catalog::with_capacity(8192);
        let mut key = Vec::new();
        let buckets = [
            "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "+Inf",
        ];
        let methods = ["GET", "POST", "PUT", "DELETE"];
        let statuses = ["200", "201", "400", "500"];
        for c in 0..2u32 {
            let (cluster, region) = (format!("c{c}"), format!("r{c}"));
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
        let mut ids: Vec<u32> = (0..cat.len() as u32).collect();
        let ranks = estimate_ranks(&cat, &ids);
        assert!(
            ranks[b"service".as_slice()] < ranks[b"le".as_slice()],
            "entity label `service` must rank ahead of cycling bucket label `le`"
        );
        sort_by_cluster(&cat, &mut ids);
        let (mut runs, mut in_run) = (0usize, false);
        for &id in &ids {
            let hit = cat.label(id, "service") == "svc-03";
            if hit && !in_run {
                runs += 1;
            }
            in_run = hit;
        }
        // `cluster`/`region`(2) * `az`(2) * `method`(4) * `status`(4) = 64 runs of 10 contiguous `le` buckets
        // (vs 640 scattered 1-element runs if cycling `le` were ranked ahead of `service`).
        assert_eq!(
            runs, 64,
            "expected 64 contiguous 10-bucket runs, got {runs}"
        );
    }

    #[test]
    fn coarse_tier_scrape_order_ranks_entity_labels_before_high_churn_le() {
        let mut cat = Catalog::with_capacity(4096);
        let mut key = Vec::new();
        let buckets = ["0.01", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "+Inf"];
        for az in 0..3u32 {
            let az_s = format!("az-{az}");
            for svc in 0..12u32 {
                let svc_s = format!("svc-{svc:02}");
                for &le in &buckets {
                    key.clear();
                    encode_key(
                        &mut [
                            (NAME, "req_duration_bucket"),
                            ("az", &az_s),
                            ("service", &svc_s),
                            ("le", le),
                        ],
                        &mut key,
                    )
                    .unwrap();
                    cat.insert(fingerprint(&key), &key).unwrap();
                }
            }
        }
        let ids: Vec<u32> = (0..cat.len() as u32).collect();
        let ranks = estimate_ranks(&cat, &ids);
        // `le` has lower cardinality (8) than `service` (12), yet cycles every series (>50% churn),
        // so coarse tiering still places entity labels ahead of `le`.
        assert!(ranks[b"az".as_slice()] < ranks[b"service".as_slice()]);
        assert!(ranks[b"service".as_slice()] < ranks[b"le".as_slice()]);
    }

    #[test]
    fn minor_arrival_jitter_below_50pct_never_perturbs_ascending_card_name_order() {
        let mut cat = Catalog::with_capacity(4096);
        let mut key = Vec::new();
        // Give higher-card `service` (card=6) a tiny flip rate (~1%), while lower-card `env` (card=2)
        // and `region` (card=2) jitter at ~12% and ~30%, and `tier` (card=4) jitters at ~20%.
        // All are < 50% churn, so rank order must remain pure ascending (card, name).
        for i in 0..1200u32 {
            let svc = format!("svc-{}", (i / 200) % 6);
            let tier = format!("t-{}", (i / 5) % 4);
            let env = if (i / 8) % 2 == 0 { "prod" } else { "staging" };
            let region = if (i / 3) % 2 == 0 { "us-e" } else { "us-w" };
            key.clear();
            encode_key(
                &mut [
                    (NAME, "rpc_total"),
                    ("service", &svc),
                    ("tier", &tier),
                    ("env", env),
                    ("region", region),
                    ("seq", &format!("{i:04}")),
                ],
                &mut key,
            )
            .unwrap();
            cat.insert(fingerprint(&key), &key).unwrap();
        }
        let ids: Vec<u32> = (0..cat.len() as u32).collect();
        let ranks = estimate_ranks(&cat, &ids);
        let order = [
            ranks[b"env".as_slice()],
            ranks[b"region".as_slice()],
            ranks[b"tier".as_slice()],
            ranks[b"service".as_slice()],
        ];
        assert!(
            order.windows(2).all(|w| w[0] < w[1]),
            "expected pure ascending (card, name) despite <50% jitter, got {order:?}"
        );
    }

    #[test]
    fn fully_randomized_arrival_degrades_cleanly_to_ascending_card_name_order() {
        let mut cat = Catalog::with_capacity(4096);
        let mut key = Vec::new();
        let mut rows = Vec::new();
        for env in ["prod", "stage"] {
            for az in ["az0", "az1", "az2"] {
                for cluster in ["c0", "c1", "c2", "c3"] {
                    for method in ["GET", "POST", "PUT", "DEL"] {
                        for svc in 0..8u32 {
                            let svc_s = format!("svc-{svc}");
                            for le in ["0.01", "0.05", "0.1", "0.5", "1", "2", "5", "10", "+Inf"] {
                                rows.push((env, az, cluster, method, svc_s.clone(), le));
                            }
                        }
                    }
                }
            }
        }
        // Deterministic Fisher-Yates shuffle to simulate fully randomized arrival order.
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        for i in (1..rows.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = ((seed >> 33) as usize) % (i + 1);
            rows.swap(i, j);
        }
        for (env, az, cluster, method, svc, le) in &rows {
            key.clear();
            encode_key(
                &mut [
                    (NAME, "http_dur_bucket"),
                    ("env", env),
                    ("az", az),
                    ("cluster", cluster),
                    ("method", method),
                    ("service", svc),
                    ("le", le),
                ],
                &mut key,
            )
            .unwrap();
            cat.insert(fingerprint(&key), &key).unwrap();
        }
        let ids: Vec<u32> = (0..cat.len() as u32).collect();
        let ranks = estimate_ranks(&cat, &ids);
        // Ascending (card, name): env(2) < az(3) < cluster(4) < method(4) < service(8) < le(9).
        let order = [
            ranks[b"env".as_slice()],
            ranks[b"az".as_slice()],
            ranks[b"cluster".as_slice()],
            ranks[b"method".as_slice()],
            ranks[b"service".as_slice()],
            ranks[b"le".as_slice()],
        ];
        assert!(
            order.windows(2).all(|w| w[0] < w[1]),
            "expected pure ascending (card, name) under random arrival, got {order:?}"
        );
    }
}

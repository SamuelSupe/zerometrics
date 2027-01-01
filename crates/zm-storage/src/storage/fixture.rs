//! Deterministic two-hour offline warm-up and auditor (`#[cfg(feature = "bench")]`).
use super::{
    checkpoint::{self, Manifest},
    dictionary,
    head::{LatestSummary, last_from_sample},
    journal::{Journal, SERIES, WAL, le_u32},
    segment, wal,
};
use crate::{
    model::{self, DELTA, DETAIL_HEADER, HISTOGRAM, Metadata, MetricKind, NAME, Point, SampleRef},
    wire::{Count, Histogram, Span, ZeroCount},
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use rayon::prelude::*;
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU32, Ordering},
    time::Instant,
};

const NAMES: [&str; 5] = [
    "zm_v1_total",
    "zm_v2_total",
    "zm_otel_total",
    "zm_delta_total",
    "zm_latency",
];
const SEED: usize = 720;
const POOL: u32 = 1000;
const CADENCE: i64 = 10_000;

pub struct Fixture {
    config: crate::config::Config,
    identity: crate::tenant::Identity,
    dir: PathBuf,
    pools: u32,
    base: i64,
}

fn delay(pool: u32) -> usize {
    match pool % 10 {
        0 => 718,
        1 => 30,
        _ => 2,
    }
}
fn due(pool: u32, host: u32, k: usize) -> usize {
    if k % 1000 == host as usize {
        k + delay(pool)
    } else {
        k
    }
}
fn bits(kind: usize, host: u32, k: usize) -> u64 {
    let v = match kind {
        3 => (host % 5 + 1) as u64,
        4 => 80 * (k as u64 + 1),
        _ => 1024 * (host as u64 + 1) + k as u64 + 1,
    };
    (v as f64).to_bits()
}

impl Fixture {
    pub fn new(
        config: crate::config::Config,
        tenant: crate::tenant::TenantId,
        pools: u32,
        base: i64,
    ) -> Result<Self> {
        ensure!(
            (200..=20_000).contains(&pools) && pools.is_multiple_of(200),
            "pools must be a multiple of 200"
        );
        ensure!(
            base > 1_000_000_000_000 && base % 1000 == 0,
            "base-ms must be whole epoch seconds in milliseconds"
        );
        config.validate()?;
        config.platform.validate(&config.cluster_id, &config)?;
        let record = config
            .platform
            .records(&config)?
            .remove(&tenant)
            .context("unknown fixture tenant")?;
        ensure!(
            record.tenant.state.writable(),
            "fixture tenant must be active"
        );
        let identity = record.engine(&config, 0, 1).identity.unwrap();
        let dir = config
            .data_dir
            .join("shards/0000/tenants")
            .join(tenant.to_string());
        Ok(Self {
            config,
            identity,
            dir,
            pools,
            base,
        })
    }
    fn kind(&self, pool: u32) -> usize {
        match pool * 100 / self.pools {
            0..=39 => 0,
            40..=79 => 1,
            80..=89 => 2,
            90..=98 => 3,
            _ => 4,
        }
    }
    fn ts(&self, k: usize) -> i64 {
        self.base + (k as i64 - SEED as i64) * CADENCE
    }
    fn templates(&self, n: usize) -> Vec<Vec<Point>> {
        (0..5)
            .map(|kind| {
                (0..n)
                    .map(|k| {
                        let (ts, bits) = (self.ts(k), bits(kind, 0, k));
                        let mut detail = vec![];
                        if kind >= 2 {
                            detail.resize(DETAIL_HEADER, 0);
                            detail[0] = match kind {
                                3 => DELTA,
                                4 => HISTOGRAM,
                                _ => 0,
                            };
                            let start = if kind == 3 {
                                ts - CADENCE
                            } else {
                                self.ts(0) - CADENCE
                            };
                            detail[1..9].copy_from_slice(&(start as u64 * 1_000_000).to_le_bytes());
                            if kind == 4 {
                                let mut deltas = vec![0; 16];
                                deltas[0] = k as i64 + 1;
                                Histogram {
                                    schema: 2,
                                    count: Some(Count::Int((k as u64 + 1) * 16)),
                                    zero_count: Some(ZeroCount::Int(0)),
                                    sum: f64::from_bits(bits),
                                    positive_spans: vec![Span {
                                        offset: 1,
                                        length: 16,
                                    }],
                                    positive_deltas: deltas,
                                    ..Default::default()
                                }
                                .encode(&mut detail)
                                .unwrap();
                            }
                        }
                        Point {
                            ts,
                            bits,
                            detail: detail.into(),
                        }
                    })
                    .collect()
            })
            .collect()
    }
    fn key(&self, id: u32, buf: &mut Vec<u8>) -> Result<()> {
        let (pool, host) = (id / POOL, id % POOL);
        buf.clear();
        model::encode_key(
            &mut [
                (NAME, NAMES[self.kind(pool)]),
                ("cluster", "production"),
                ("instance", &format!("host-{host}")),
                ("job", "api"),
                ("pool", &pool.to_string()),
                ("service", &format!("svc-{}", host % 10)),
                ("zone", &format!("zone-{}", host / 10 % 4)),
            ],
            buf,
        )
    }
    fn count(&self) -> u64 {
        (0..self.pools)
            .map(|p| SEED as u64 * 1000 - delay(p) as u64)
            .sum()
    }
    pub fn seed(&self) -> Result<()> {
        let start = Instant::now();
        fs::create_dir(&self.config.data_dir)?;
        let node = crate::tenant::local::Local::open(self.config.clone())?;
        ensure!(
            node.path(self.identity.tenant) == self.dir,
            "wrong fixture namespace"
        );
        fs::create_dir_all(&self.dir)?;
        let mut manifest = Manifest::open_for(&self.dir, Some(&self.identity))?;
        let (series, templates) = (self.pools * POOL, self.templates(SEED));
        let mut defs = Journal::new_bound(&self.dir, "series.log", SERIES, Some(&self.identity))?;
        let (mut buf, mut key) = (Vec::new(), Vec::new());
        for (i, name) in NAMES.iter().enumerate() {
            let kind = if i == 4 {
                MetricKind::Histogram
            } else {
                MetricKind::Counter
            };
            dictionary::metadata(
                &mut buf,
                name,
                &Metadata {
                    kind,
                    ..Default::default()
                },
            )?;
        }
        let mut latest = LatestSummary::new(series as usize);
        for id in 0..series {
            self.key(id, &mut key)?;
            dictionary::define(&mut buf, &key);
            if buf.len() >= 4 << 20 {
                defs.append(&buf)?;
                buf.clear();
            }
            let slot = if id % POOL == SEED as u32 - 1 {
                SEED - 2
            } else {
                SEED - 1
            };
            latest.record(
                id,
                last_from_sample(templates[self.kind(id / POOL)][slot].as_ref()),
            );
        }
        if !buf.is_empty() {
            defs.append(&buf)?;
        }
        defs.sync()?;
        checkpoint::write_latest(&self.dir, 1, &latest)?;
        drop(latest);
        let dictionary_s = start.elapsed().as_secs_f64();
        eprintln!("built {series} series in {dictionary_s:.2}s");
        let parts = (0..self.pools.div_ceil(100))
            .into_par_iter()
            .map(|partition| {
                let file = format!(
                    "part-{:016x}-0-4.zms",
                    0x8000_0000_0000_0000u64 + partition as u64
                );
                segment::generate(&self.dir, file, 4, |builder| {
                    let mut row = Vec::with_capacity(SEED);
                    for pool in partition * 100..((partition + 1) * 100).min(self.pools) {
                        let kind = self.kind(pool);
                        for host in 0..POOL {
                            row.clear();
                            for (k, pt) in templates[kind].iter().enumerate() {
                                if due(pool, host, k) < SEED {
                                    row.push(SampleRef {
                                        bits: bits(kind, host, k),
                                        ..pt.as_ref()
                                    });
                                }
                            }
                            builder.add(pool * POOL + host, &row)?;
                        }
                    }
                    Ok(())
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let n: u64 = parts.iter().map(|p| p.count).sum();
        ensure!(n == self.count(), "seed count mismatch");
        let bytes: u64 = parts.iter().map(|p| p.size).sum();
        (
            manifest.series,
            manifest.count,
            manifest.parts,
            manifest.through,
        ) = (series as usize, n, parts, 1);
        manifest.publish(&self.dir)?;
        println!(
            "{}",
            json!({"samples":n,"delayed":series as u64*SEED as u64-n,"series":series,"base_ms":self.base,
            "first_ms":self.ts(0),"last_ms":self.ts(SEED-1),"block_bytes":bytes,"series_bytes":defs.length,
            "dictionary_s":dictionary_s,"seconds":start.elapsed().as_secs_f64()})
        );
        Ok(())
    }
    pub fn verify(&self, ledger: Option<&Path>, issued: Option<&Path>) -> Result<()> {
        use super::head::Head;
        use fs2::FileExt;
        let start = Instant::now();
        let mut log = Ledger {
            frames: self.pools as usize / 2,
            ..Default::default()
        };
        if let Some(p) = ledger {
            log.read(p, true)?;
        }
        if let Some(p) = issued {
            log.read(p, false)?;
        }
        let guard = fs::File::open(self.config.data_dir.join("LOCK"))?;
        FileExt::try_lock_shared(&guard).context("stop the database before auditing")?;
        let lock = self
            .dir
            .join("LOCK")
            .exists()
            .then(|| -> Result<_> {
                let f = fs::File::open(self.dir.join("LOCK"))?;
                FileExt::try_lock_shared(&f).context("stop the database before auditing")?;
                Ok(f)
            })
            .transpose()?;
        ensure!(
            self.dir.join("MANIFEST").is_file(),
            "missing snapshot manifest"
        );
        let m = Manifest::open(&self.dir)?;
        ensure!(
            m.identity.as_ref() == Some(&self.identity),
            "unexpected fixture identity"
        );
        let (expected_series, mut id, mut key) = (self.pools * POOL, 0u32, vec![]);
        Journal::recover_bound(
            &self.dir.join("series.log"),
            SERIES,
            Some(&self.identity),
            false,
            |mut frame| {
                while !frame.is_empty() {
                    let n = u16::from_le_bytes(
                        frame.get(..2).context("short label header")?.try_into()?,
                    ) as usize;
                    frame = &frame[2..];
                    if n == 0 {
                        ensure!(frame.len() >= 4, "missing metadata size");
                        let len = le_u32(frame) as usize;
                        frame = frame.get(len + 4..).context("metadata truncated")?;
                    } else {
                        if id < expected_series {
                            self.key(id, &mut key)?;
                            ensure!(
                                frame.get(..n) == Some(key.as_slice()),
                                "label mismatch for series {id}"
                            );
                        }
                        id += 1;
                        frame = frame.get(n..).context("series truncated")?;
                    }
                }
                Ok(())
            },
        )?;
        ensure!(id >= expected_series, "incomplete dictionary");
        let parts = m.load_parts(&self.dir)?;
        let mut heads = vec![];
        for n in checkpoint::wals(&self.dir, m.through)? {
            let mut head = Head::for_series(id as usize);
            Journal::recover_bound(
                &self.dir.join(checkpoint::wal_name(n)),
                WAL,
                Some(&self.identity),
                false,
                |data| {
                    wal::decode(data, |sid, p, late| {
                        ensure!(sid < id, "invalid series in WAL");
                        head.append(sid, p, late);
                        Ok(())
                    })
                },
            )?;
            heads.push(head);
        }
        let rounds = SEED + log.slots.len() / log.frames;
        let rpf = rounds - SEED;
        let per_ack: Vec<_> = (0..log.slots.len()).map(|_| AtomicU32::new(0)).collect();
        let (template, opened) = (self.templates(rounds), start.elapsed().as_secs_f64());
        let results = (0..expected_series.div_ceil(512))
            .into_par_iter()
            .map(|part| -> Result<[u64; 4]> {
                let ids: Vec<_> = (part * 512..((part + 1) * 512).min(expected_series)).collect();
                let (mut buf, mut rows) = (segment::Buffers::default(), vec![vec![]; ids.len()]);
                for seg in &parts {
                    seg.collect(&ids, i64::MIN, i64::MAX, &mut rows, &mut buf)?;
                }
                let mut counts = [0u64; 4];
                let (first, last) = (ids[0] / (2 * POOL), ids[ids.len() - 1] / (2 * POOL));
                let mut recovered = vec![0u32; (last - first + 1) as usize * rpf];
                for (&sid, row) in ids.iter().zip(&mut rows) {
                    for h in &heads {
                        h.collect(sid, h.len(), i64::MIN, i64::MAX, row);
                    }
                    if !row.is_sorted_by_key(|p| p.ts) {
                        row.sort_unstable_by_key(|p| p.ts);
                    }
                    let (pool, host, kind, mut prev) =
                        (sid / POOL, sid % POOL, self.kind(sid / POOL), i64::MIN);
                    for p in row {
                        ensure!(p.ts > prev, "duplicate timestamp in series {sid}");
                        prev = p.ts;
                        let delta = p.ts - self.ts(0);
                        ensure!(
                            delta >= 0 && delta % CADENCE == 0,
                            "off-grid timestamp in series {sid}"
                        );
                        let k = (delta / CADENCE) as usize;
                        ensure!(
                            k < rounds
                                && p.bits == bits(kind, host, k)
                                && p.detail == template[kind][k].detail,
                            "data mismatch at series {sid}, slot {k}"
                        );
                        let arrived = due(pool, host, k);
                        match (arrived < SEED, log.disposition(pool, arrived)) {
                            (true, _) => counts[0] += 1,
                            (false, 1) => {
                                counts[1] += 1;
                                recovered
                                    [((pool / 2 - first) as usize) * rpf + (arrived - SEED)] += 1;
                            }
                            (false, 2) => counts[2] += 1,
                            _ => counts[3] += 1,
                        }
                    }
                }
                for frame in first..=last {
                    for round in 0..rpf {
                        let slot = round * log.frames + frame as usize;
                        if log.slots[slot] == 1 {
                            per_ack[slot].fetch_add(
                                recovered[(frame - first) as usize * rpf + round],
                                Ordering::Relaxed,
                            );
                        }
                    }
                }
                Ok(counts)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut counts = [0u64; 4];
        for p in results {
            for (to, n) in counts.iter_mut().zip(p) {
                *to += n;
            }
        }
        drop(lock);
        let missing = log.confirmed.saturating_sub(counts[1]);
        let mut affected = Vec::new();
        for (i, n) in per_ack.into_iter().enumerate() {
            if log.slots[i] != 1 {
                continue;
            }
            let count = n.into_inner();
            ensure!(count <= 2 * POOL, "too many samples charged to slot {i}");
            if count < 2 * POOL {
                affected.push((log.ack_us[i], 2 * POOL - count));
            }
        }
        ensure!(
            affected.iter().map(|(_, n)| *n as u64).sum::<u64>() == missing,
            "per-batch losses do not reconcile"
        );
        println!(
            "{}",
            json!({"expected_seed":self.count(),"verified_seed":counts[0],"acknowledged":log.confirmed,
            "verified_acknowledged":counts[1],"missing":missing,"uncertain_sent":log.uncertain,
            "affected_acks":affected.len(),"partial_acks":affected.iter().filter(|(_,n)|*n<2000).count(),
            "first_missing_ack_us":affected.iter().map(|(t,_)|*t).min(),"last_missing_ack_us":affected.iter().map(|(t,_)|*t).max(),
            "uncertain_recovered":counts[2],"unexpected":counts[3],"open_s":opened,"series":expected_series,
            "partitions":expected_series.div_ceil(512),"seconds":start.elapsed().as_secs_f64()})
        );
        ensure!(
            counts[0] == self.count() && log.confirmed == counts[1] && counts[3] == 0,
            "audit mismatch"
        );
        Ok(())
    }
}

#[derive(Default)]
struct Ledger {
    slots: Vec<u8>,
    ack_us: Vec<i64>,
    confirmed: u64,
    uncertain: u64,
    frames: usize,
}
impl Ledger {
    fn read(&mut self, path: &Path, success: bool) -> Result<()> {
        let data = fs::read(path)?;
        ensure!(
            data.starts_with(b"ZMAC0001") && (data.len() - 8).is_multiple_of(32),
            "invalid acknowledgement ledger"
        );
        for record in data[8..].as_chunks::<32>().0 {
            let (i, frame) = (le_u32(record) as usize, le_u32(&record[4..]) as usize);
            let round = i / self.frames;
            ensure!(
                frame < self.frames && round < 100_000,
                "invalid request identifier"
            );
            let slot = round * self.frames + frame;
            if slot >= self.slots.len() {
                self.slots.resize((round + 1) * self.frames, 0);
                self.ack_us.resize(self.slots.len(), 0);
            }
            ensure!(
                self.slots[slot] == 0,
                "duplicate acknowledged frame {frame} at round {round}"
            );
            self.slots[slot] = if success { 1 } else { 2 };
            if success {
                self.confirmed += 2000;
                self.ack_us[slot] = i64::from_le_bytes(record[16..24].try_into().unwrap());
            } else {
                self.uncertain += 2000;
            }
        }
        Ok(())
    }
    fn disposition(&self, pool: u32, round: usize) -> u8 {
        if round < SEED {
            1
        } else {
            self.slots
                .get((round - SEED) * self.frames + pool as usize / 2)
                .copied()
                .unwrap_or(0)
        }
    }
}

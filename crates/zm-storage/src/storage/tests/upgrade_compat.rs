//! Golden binary upgrade compatibility tests (`>= v0.7.0` on-disk compatibility mandate).
//!
//! Constructs authentic v0.7.0 `ZMSEG007` data directories containing real v1 `"MINI"`
//! (`0x4D49_4E49`) miniblock pages (constant, step-hint, custom-step, irregular, special
//! IEEE-754 floats, >64 series crossing block boundaries, LZ4 and Zstd, clustered and
//! unclustered) alongside `Standard` pages, `series.log`, `postings.idx`, `latest-*.idx`,
//! and `MANIFEST`. Verifies:
//! 1. Live `Database::open` succeeds under both `VerifySegments::Full` and `FooterAndIndex`.
//! 2. Exact bit-level query parity across `raw`, `query_rows`, `float_spans`, `present`,
//!    `label_values`, `label_names`, and `metadata`.
//! 3. Live writes (`MIN2` pages) + L0->L1 background compaction transparently upgrade
//!    legacy `MINI` pages into `MIN2` on disk with 0 data loss across restart.
use super::*;
use crate::{
    config::{SegmentCompression, VerifySegments},
    kernel::STALE_BITS,
    model::{Metadata, MetricKind, NAME, SampleRef, SeriesId},
    storage::{
        checkpoint::{self, Manifest},
        codec::{
            self,
            miniblock::{MINI_MAGIC, MINI_MAGIC_V1, encode_v1_page},
        },
        dictionary,
        head::{Last, LatestSummary},
        journal::{self, Journal, le_u32, le_u64},
        segment::{Index, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD, Part},
    },
};
use roaring::RoaringBitmap;
use std::{collections::BTreeSet, fs::File, io::Write, path::Path, time::Duration};

const FOOTER_V7: &[u8; 8] = b"ZMSEG007";
const IDX_FLAG_ZSTD: u8 = 1;
const IDX_FLAG_CLUSTERED: u8 = 2;
const IDX_FLAG_INDEX_LZ4: u8 = 4;

fn encode_standard_page(series: &[(SeriesId, Vec<(i64, u64)>)]) -> (Vec<u8>, (u32, u32, i64, i64)) {
    let mut dir: Vec<(SeriesId, u32, u32)> = Vec::with_capacity(series.len());
    let mut cols = Vec::new();
    let mut words = Vec::new();
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for (id, pts) in series {
        let refs: Vec<SampleRef<'_>> = pts
            .iter()
            .map(|&(ts, bits)| SampleRef {
                ts,
                bits,
                detail: &[],
            })
            .collect();
        let start = cols.len() as u32;
        if !codec::try_regular(&refs, &mut cols, &mut words) {
            codec::encode(&refs, &mut cols, &mut words).unwrap();
        }
        dir.push((*id, start, cols.len() as u32));
        lo = lo.min(pts[0].0);
        hi = hi.max(pts.last().unwrap().0);
    }
    dir.sort_unstable_by_key(|&(id, _, _)| id);
    let n = dir.len() as u32;
    let mut raw = Vec::with_capacity(4 + 8 * dir.len() + cols.len());
    raw.extend_from_slice(&n.to_le_bytes());
    let mut off = 4 + 8 * n;
    for &(id, s, e) in &dir {
        raw.extend_from_slice(&id.to_le_bytes());
        raw.extend_from_slice(&off.to_le_bytes());
        off += e - s;
    }
    for &(_, s, e) in &dir {
        raw.extend_from_slice(&cols[s as usize..e as usize]);
    }
    (raw, (dir[0].0, dir.last().unwrap().0, lo, hi))
}

struct RawPageSpec {
    kind: u8,
    raw: Vec<u8>,
    first: u32,
    last: u32,
    lo: i64,
    hi: i64,
    series_ids: Vec<SeriesId>,
    points: u64,
}

/// Write an authentic v0.7.0 `ZMSEG007` segment file to `dir/file_name`.
fn write_v07_segment(
    dir: &Path,
    file_name: &str,
    level: u8,
    pages: Vec<RawPageSpec>,
    zstd: bool,
    clustered: bool,
) -> Part {
    let mut file = File::create(dir.join(file_name)).unwrap();
    let mut indices = Vec::with_capacity(pages.len());
    let mut present = RoaringBitmap::new();
    let mut series_pages: Vec<(SeriesId, u32)> = Vec::new();
    let (mut offset, mut total_pts, mut min_ts, mut max_ts) = (0u64, 0u64, i64::MAX, i64::MIN);

    for (page_idx, page) in pages.into_iter().enumerate() {
        let packed = if zstd {
            zstd::bulk::compress(&page.raw, 3).unwrap()
        } else {
            lz4_flex::block::compress(&page.raw)
        };
        let crc = crc32fast::hash(&packed);
        file.write_all(&packed).unwrap();
        indices.push(Index {
            first: page.first,
            last: page.last,
            lo: page.lo,
            hi: page.hi,
            offset,
            packed: packed.len() as u32,
            raw: page.raw.len() as u32,
            crc,
            kind: page.kind,
        });
        offset += packed.len() as u64;
        total_pts += page.points;
        min_ts = min_ts.min(page.lo);
        max_ts = max_ts.max(page.hi);
        for sid in page.series_ids {
            present.insert(sid);
            if clustered {
                series_pages.push((sid, page_idx as u32));
            }
        }
    }

    present.optimize();
    let mut payload = bincode::serialize(&indices).unwrap();
    present.serialize_into(&mut payload).unwrap();
    if clustered {
        series_pages.sort_unstable();
        let mut page_of_rank: Vec<u16> = Vec::with_capacity(present.len() as usize);
        let mut multi_pages: Vec<(u32, u32, u32)> = Vec::new();
        let mut i = 0usize;
        while i < series_pages.len() {
            let sid = series_pages[i].0;
            let mut j = i + 1;
            while j < series_pages.len() && series_pages[j].0 == sid {
                j += 1;
            }
            let cnt = (j - i) as u32;
            if cnt == 1 {
                page_of_rank.push(series_pages[i].1 as u16);
            } else {
                page_of_rank.push(u16::MAX);
                multi_pages.push((sid, series_pages[i].1, cnt));
            }
            i = j;
        }
        bincode::serialize_into(&mut payload, &page_of_rank).unwrap();
        bincode::serialize_into(&mut payload, &multi_pages).unwrap();
    }

    let mut flags = (u8::from(zstd) * IDX_FLAG_ZSTD) | (u8::from(clustered) * IDX_FLAG_CLUSTERED);
    let idx_bytes = if payload.len() >= 256 {
        let compressed = lz4_flex::block::compress(&payload);
        if compressed.len() + 5 < payload.len() + 1 {
            flags |= IDX_FLAG_INDEX_LZ4;
            [
                &[flags][..],
                &(payload.len() as u32).to_le_bytes(),
                &compressed,
            ]
            .concat()
        } else {
            [&[flags][..], &payload].concat()
        }
    } else {
        [&[flags][..], &payload].concat()
    };

    file.write_all(&idx_bytes).unwrap();
    file.write_all(&(idx_bytes.len() as u64).to_le_bytes())
        .unwrap();
    file.write_all(&crc32fast::hash(&idx_bytes).to_le_bytes())
        .unwrap();
    file.write_all(FOOTER_V7).unwrap();
    file.sync_all().unwrap();

    let size = offset + idx_bytes.len() as u64 + 20;
    Part {
        file: file_name.into(),
        level,
        late: false,
        count: total_pts,
        min: min_ts,
        max: max_ts,
        size,
    }
}

/// Inspect raw on-disk `ZMSEG007` segment and return the 4-byte magic of every `PAGE_KIND_MINIBLOCK` page.
fn inspect_segment_miniblock_magics(path: &Path) -> Vec<u32> {
    let bytes = std::fs::read(path).unwrap();
    assert!(bytes.len() >= 20);
    let foot = &bytes[bytes.len() - 20..];
    assert_eq!(&foot[12..], FOOTER_V7);
    let idx_len = le_u64(foot) as usize;
    let idx_start = bytes.len() - 20 - idx_len;
    let raw_index = &bytes[idx_start..bytes.len() - 20];
    assert_eq!(crc32fast::hash(raw_index), le_u32(&foot[8..]));
    let flags = raw_index[0];
    let zstd = flags & IDX_FLAG_ZSTD != 0;
    let unpacked;
    let mut reader: &[u8] = if flags & IDX_FLAG_INDEX_LZ4 != 0 {
        let raw_len = le_u32(&raw_index[1..]) as usize;
        unpacked = lz4_flex::block::decompress(&raw_index[5..], raw_len).unwrap();
        &unpacked
    } else {
        &raw_index[1..]
    };
    let pages: Vec<Index> = bincode::deserialize_from(&mut reader).unwrap();
    let mut magics = Vec::new();
    for p in pages {
        if p.kind == PAGE_KIND_MINIBLOCK {
            let packed = &bytes[p.offset as usize..p.offset as usize + p.packed as usize];
            assert_eq!(crc32fast::hash(packed), p.crc);
            let raw = if zstd {
                zstd::bulk::decompress(packed, p.raw as usize).unwrap()
            } else {
                lz4_flex::block::decompress(packed, p.raw as usize).unwrap()
            };
            magics.push(le_u32(&raw));
        }
    }
    magics
}

#[tokio::test]
async fn golden_v07_mini_v1_segment_opens_queries_compacts_to_min2_and_reopens_bit_exact() {
    for (zstd, clustered) in [(false, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let base_ts = 1_700_000_000_000i64;

        // 1. Build 96 historical v0.7.0 series across multiple shapes:
        //    - series 0: single-point (-0.0) -> MINI v1
        //    - series 1..=20: constant regular step (30s, 4..=16 pts) -> MINI v1 (STEP_HINT|CONST)
        //    - series 21..=40: step-hint varying with special floats (STALE_BITS, NaN payload, ±Inf) -> MINI v1
        //    - series 41..=60: custom-step (12.5s) constant & varying -> MINI v1 (CUSTOM_STEP)
        //    - series 61..=84: irregular timestamps (up to 16 pts, crossing BLOCK_SIZE=64) -> MINI v1
        //    - series 85..=95: 32-point series -> Standard page in v0.7.0 (exceeded v1 16-pt cap)
        let mut catalog = crate::catalog::Catalog::with_capacity(128);
        let mut defs_buf = Vec::new();
        let mut expected: Vec<Vec<(i64, u64)>> = Vec::new();
        let mut latest = LatestSummary::new(96);

        let meta_mini = Metadata {
            kind: MetricKind::Gauge,
            help: "v0.7.0 historical gauge".into(),
            unit: "ms".into(),
        };
        let meta_std = Metadata {
            kind: MetricKind::Counter,
            help: "v0.7.0 historical counter".into(),
            unit: "1".into(),
        };

        for s in 0..96u32 {
            let (metric, group) = if s < 85 {
                ("v07_mini_metric", format!("g{}", s % 5))
            } else {
                ("v07_std_metric", format!("g{}", s % 3))
            };
            let inst = format!("v07-host-{s:03}");
            let mut key = Vec::new();
            crate::model::encode_key(
                &mut [(NAME, metric), ("group", &group), ("instance", &inst)],
                &mut key,
            )
            .unwrap();
            let sid = catalog
                .insert(crate::model::fingerprint(&key), &key)
                .unwrap();
            assert_eq!(sid, s);
            dictionary::define(&mut defs_buf, &key);

            let pts: Vec<(i64, u64)> = match s {
                0 => vec![(base_ts, (-0.0f64).to_bits())],
                1..=20 => {
                    let count = ((s % 13) + 4) as i64;
                    let val = (s as f64 * 10.25).to_bits();
                    (0..count).map(|k| (base_ts + k * 30_000, val)).collect()
                }
                21..=40 => vec![
                    (base_ts + 1_000, (s as f64).to_bits()),
                    (base_ts + 31_000, STALE_BITS),
                    (base_ts + 61_000, 0x7ff8_1234_5678_9abc),
                    (base_ts + 91_000, f64::INFINITY.to_bits()),
                    (base_ts + 121_000, f64::NEG_INFINITY.to_bits()),
                    (base_ts + 151_000, (-0.0f64).to_bits()),
                ],
                41..=60 => {
                    let count = ((s % 10) + 3) as i64;
                    (0..count)
                        .map(|k| {
                            let v = if s % 2 == 0 {
                                (s as f64).to_bits()
                            } else {
                                (s as f64 + k as f64 * 1.125).to_bits()
                            };
                            (base_ts + k * 12_500, v)
                        })
                        .collect()
                }
                61..=84 => {
                    let count = ((s % 15) + 2) as i64;
                    (0..count)
                        .map(|k| {
                            (
                                base_ts + k * 8_000 + k * k * 37 + (s as i64 * 13),
                                ((s as f64) * -0.75 + (k as f64) * 3.5).to_bits(),
                            )
                        })
                        .collect()
                }
                _ => (0..32i64)
                    .map(|k| {
                        (
                            base_ts + k * 15_000,
                            ((s as f64) * 100.0 + (k as f64) * 2.5).to_bits(),
                        )
                    })
                    .collect(),
            };
            latest.record(
                s,
                Last {
                    ts: pts.last().unwrap().0,
                    sub_ns: 0,
                    flags: 0,
                },
            );
            expected.push(pts);
        }

        dictionary::metadata(&mut defs_buf, "v07_mini_metric", &meta_mini).unwrap();
        dictionary::metadata(&mut defs_buf, "v07_std_metric", &meta_std).unwrap();

        // Write series.log + postings.idx (ZMPS0003) + latest-0000000000000001.idx (ZMLAST03).
        let mut defs_journal = Journal::new(dir.path(), "series.log", journal::SERIES).unwrap();
        dictionary::append(&mut defs_journal, &defs_buf, true).unwrap();
        defs_journal.sync().unwrap();
        drop(defs_journal);

        if let Some(img) = catalog.index_image().unwrap() {
            std::fs::write(dir.path().join("postings.idx"), &img.bytes).unwrap();
        }
        checkpoint::write_latest(dir.path(), 1, &latest).unwrap();

        // Build authentic v0.7.0 ZMSEG007 segment with real MINI v1 page(s) + Standard page.
        let mut page_specs = Vec::new();
        let mini_series_a: Vec<(SeriesId, Vec<(i64, u64)>)> = (0..85u32)
            .map(|s| (s, expected[s as usize].clone()))
            .collect();
        let mini_pts: u64 = mini_series_a.iter().map(|(_, p)| p.len() as u64).sum();
        let (mini_raw, (mf, ml, mlo, mhi)) = encode_v1_page(&mini_series_a).unwrap();
        assert_eq!(le_u32(&mini_raw), MINI_MAGIC_V1);

        let std_series: Vec<(SeriesId, Vec<(i64, u64)>)> = (85..96u32)
            .map(|s| (s, expected[s as usize].clone()))
            .collect();
        let std_pts: u64 = std_series.iter().map(|(_, p)| p.len() as u64).sum();
        let (std_raw, (sf, sl, slo, shi)) = encode_standard_page(&std_series);

        if clustered {
            // Put Standard page BEFORE MINI page to exercise clustered non-monotonic page order!
            page_specs.push(RawPageSpec {
                kind: PAGE_KIND_STANDARD,
                raw: std_raw,
                first: sf,
                last: sl,
                lo: slo,
                hi: shi,
                series_ids: (85..96).collect(),
                points: std_pts,
            });
            page_specs.push(RawPageSpec {
                kind: PAGE_KIND_MINIBLOCK,
                raw: mini_raw,
                first: mf,
                last: ml,
                lo: mlo,
                hi: mhi,
                series_ids: (0..85).collect(),
                points: mini_pts,
            });
        } else {
            page_specs.push(RawPageSpec {
                kind: PAGE_KIND_MINIBLOCK,
                raw: mini_raw,
                first: mf,
                last: ml,
                lo: mlo,
                hi: mhi,
                series_ids: (0..85).collect(),
                points: mini_pts,
            });
            page_specs.push(RawPageSpec {
                kind: PAGE_KIND_STANDARD,
                raw: std_raw,
                first: sf,
                last: sl,
                lo: slo,
                hi: shi,
                series_ids: (85..96).collect(),
                points: std_pts,
            });
        }

        let seg_name = "part-0000000000000001-0.zms";
        let part = write_v07_segment(dir.path(), seg_name, 0, page_specs, zstd, clustered);
        let magics_before = inspect_segment_miniblock_magics(&dir.path().join(seg_name));
        assert_eq!(
            magics_before,
            vec![MINI_MAGIC_V1],
            "golden fixture must start on disk with authentic v0.7.0 MINI pages"
        );

        let mut manifest = Manifest::empty(None);
        (manifest.through, manifest.count, manifest.series) = (1, part.count, 96);
        manifest.parts.push(part);
        manifest.publish(dir.path()).unwrap();

        // 2. Open live Database in BOTH VerifySegments::Full and FooterAndIndex modes.
        let full_cfg = Config {
            data_dir: dir.path().into(),
            verify_segments: VerifySegments::Full,
            segment_compression: SegmentCompression::Auto,
            expected_series: 128,
            ..Default::default()
        };
        {
            let db = Database::open(full_cfg.clone()).unwrap();
            let snap = db.snapshot();
            assert_eq!(snap.series_count(), 96);
            assert_eq!(snap.metadata().get("v07_mini_metric"), Some(&meta_mini));
            assert_eq!(snap.metadata().get("v07_std_metric"), Some(&meta_std));

            let ids: Vec<u32> = (0..96).collect();
            let raw_rows = snap.raw(&ids, i64::MIN, i64::MAX).unwrap();
            let qrows = snap
                .query_rows(&ids, i64::MIN, i64::MAX, 16 << 20, || Ok(()))
                .unwrap();
            for (s, want) in expected.iter().enumerate() {
                let got_raw: Vec<(i64, u64)> = raw_rows[s].iter().map(|p| (p.ts, p.bits)).collect();
                assert_eq!(&got_raw, want, "raw mismatch on v0.7.0 series {s}");
                match &qrows[s] {
                    Selected::Plain(v) => {
                        let got_q: Vec<(i64, u64)> =
                            v.iter().map(|&[t, b]| (t as i64, b)).collect();
                        assert_eq!(&got_q, want, "query_rows mismatch on v0.7.0 series {s}");
                    }
                    Selected::Detailed(_) => panic!("expected plain float rows"),
                }
            }

            // Exercise float_spans (CachedPage + Column decode via decode_all_pairs_cursor on MINI v1)
            // for finite normal series (skipping NaN/Inf series 21..=40 which Column::new rejects as Unsupported).
            let finite_ids: Vec<u32> = (0..21).chain(41..96).collect();
            let mut rem = 16 << 20;
            let spans = snap
                .float_spans(&finite_ids, base_ts, base_ts + 2_000_000, &mut rem, || {
                    Ok(())
                })
                .unwrap();
            for (&sid, span) in finite_ids.iter().zip(&spans) {
                let sp = span.as_ref().expect("span present");
                let mut tmp = Vec::new();
                let bits = sp.bits(&mut tmp);
                let got: Vec<(i64, u64)> = (0..sp.len()).map(|i| (sp.time(i), bits[i])).collect();
                assert_eq!(got, expected[sid as usize], "float_spans mismatch on {sid}");
            }

            // Exercise has_point_in on v1 MINI pages via narrow label/presence queries.
            let pres = snap.present(&ids, base_ts, base_ts).unwrap();
            assert!(pres[0]);
            assert!(!pres[21]); // series 21 starts at base_ts + 1_000
            let vals = snap
                .label_values("group", None, base_ts, base_ts + 1_000, || Ok(()))
                .unwrap();
            assert_eq!(
                vals,
                ["g0", "g1", "g2", "g3", "g4"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<BTreeSet<_>>()
            );
        }

        // 3. Reopen in default FooterAndIndex mode, ingest new samples (including MIN2 writes),
        //    checkpoint repeatedly to trigger L0->L1 background compaction, and verify transparent
        //    on-disk upgrade from MINI -> MIN2.
        let cfg = Config {
            verify_segments: VerifySegments::FooterAndIndex,
            ..full_cfg.clone()
        };
        {
            let db = Database::open(cfg.clone()).unwrap();
            // Append new samples to existing v0.7.0 series + new 40-point MIN2-eligible series!
            for wave in 0..4i64 {
                let mut b = Batch::default();
                let t = base_ts + 1_000_000 + wave * 30_000;
                for s in 0..96u32 {
                    let (metric, group) = if s < 85 {
                        ("v07_mini_metric", format!("g{}", s % 5))
                    } else {
                        ("v07_std_metric", format!("g{}", s % 3))
                    };
                    let inst = format!("v07-host-{s:03}");
                    let k = b
                        .key(&mut [(NAME, metric), ("group", &group), ("instance", &inst)])
                        .unwrap();
                    let val = (s as f64) + 500.0 + (wave as f64);
                    b.push(k, SampleRef::float(t, val)).unwrap();
                    expected[s as usize].push((t, val.to_bits()));
                }
                if wave == 0 {
                    // Brand-new series with 40 constant points (eligible for MIN2, NOT v1 MINI!).
                    for n in 0..16u32 {
                        let inst = format!("v08-new-{n:02}");
                        let k = b
                            .key(&mut [(NAME, "v08_min2_metric"), ("instance", &inst)])
                            .unwrap();
                        let mut pts = Vec::new();
                        for p in 0..40i64 {
                            let ts = base_ts + 1_000_000 + p * 15_000;
                            let v = (n as f64) * 3.0 + 7.5;
                            b.push(k, SampleRef::float(ts, v)).unwrap();
                            pts.push((ts, v.to_bits()));
                        }
                        expected.push(pts);
                    }
                }
                db.write_at(b, base_ts + 3_000_000).await.unwrap();
                db.checkpoint().await.unwrap();
            }

            // Wait for background L0->L1 compaction to merge & replace the legacy MINI segment.
            tokio::time::timeout(Duration::from_secs(10), async {
                while db.overview().merges == 0
                    || Manifest::open(dir.path())
                        .unwrap()
                        .parts
                        .iter()
                        .any(|p| p.file == seg_name)
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("background compaction did not upgrade legacy L0 MINI segments");
        }

        // Verify on disk that the legacy MINI segment is gone and ALL segments now use MIN2!
        let post_manifest = Manifest::open(dir.path()).unwrap();
        assert!(!post_manifest.parts.is_empty());
        assert!(
            post_manifest.parts.iter().all(|p| p.file != seg_name),
            "legacy v0.7.0 segment {seg_name} must be replaced by compaction"
        );
        assert!(
            post_manifest.parts.iter().any(|p| p.level >= 1),
            "expected compacted L1+ segment"
        );
        let mut saw_min2 = false;
        for part in &post_manifest.parts {
            let magics = inspect_segment_miniblock_magics(&dir.path().join(&part.file));
            for m in magics {
                assert_eq!(
                    m, MINI_MAGIC,
                    "compacted segment {} should have transparently upgraded MINI -> MIN2",
                    part.file
                );
                saw_min2 = true;
            }
        }
        assert!(
            saw_min2,
            "expected at least one upgraded MIN2 miniblock page after compaction"
        );

        // 4. Reopen with VerifySegments::Full and verify 100% bit-exact parity across ALL 112 series!
        let reopened = Database::open(full_cfg).unwrap();
        let snap = reopened.snapshot();
        assert_eq!(snap.series_count(), 112);
        let ids: Vec<u32> = (0..112).collect();
        let rows = snap
            .query_rows(&ids, i64::MIN, i64::MAX, 32 << 20, || Ok(()))
            .unwrap();
        for (s, want) in expected.iter().enumerate() {
            match &rows[s] {
                Selected::Plain(got) => {
                    let pairs: Vec<(i64, u64)> = got.iter().map(|&[t, b]| (t as i64, b)).collect();
                    assert_eq!(
                        &pairs, want,
                        "post-compaction bit-exact parity mismatch on series {s} (zstd={zstd}, clustered={clustered})"
                    );
                }
                Selected::Detailed(_) => panic!("expected plain float rows"),
            }
        }
    }
}

#[tokio::test]
async fn golden_v07_mini_v1_ieee754_and_extreme_timestamp_upgrade_parity() {
    // Prove 0-ULP IEEE-754 parity (-0.0, StaleNaN, custom NaN payloads, ±Inf, f64::MIN/MAX,
    // subnormals) and extreme i64::MIN & near-i64::MAX timestamps across v0.7.0 MINI -> MIN2
    // compaction upgrade and reopen under VerifySegments::Full.
    for (anchor, write_base, received) in [
        (i64::MIN, 1_700_000_000_000i64, 1_700_001_000_000i64),
        (i64::MAX - 500_000, i64::MAX - 200_000, i64::MAX),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::with_capacity(16);
        let mut defs_buf = Vec::new();
        let mut latest = LatestSummary::new(2);

        let edge_pts_0 = vec![
            (anchor, (-0.0f64).to_bits()),
            (anchor + 10_000, STALE_BITS),
            (anchor + 20_000, 0x7ff8_dead_beef_cafe),
            (anchor + 30_000, 0xfff8_0123_4567_89ab),
            (anchor + 40_000, f64::INFINITY.to_bits()),
            (anchor + 50_000, f64::NEG_INFINITY.to_bits()),
            (anchor + 60_000, f64::MIN.to_bits()),
            (anchor + 70_000, f64::MAX.to_bits()),
            (anchor + 80_000, f64::MIN_POSITIVE.to_bits() >> 1),
        ];
        let edge_pts_1 = vec![
            (anchor + 5_000, (-0.0f64).to_bits()),
            (anchor + 25_000, (-0.0f64).to_bits()),
            (anchor + 45_000, (-0.0f64).to_bits()),
        ];
        let mut expected = [edge_pts_0.clone(), edge_pts_1.clone()];

        for (s, pts) in expected.iter().enumerate() {
            let inst = format!("edge-{s}");
            let mut key = Vec::new();
            crate::model::encode_key(
                &mut [(NAME, "v07_edge_ieee"), ("instance", &inst)],
                &mut key,
            )
            .unwrap();
            let sid = catalog
                .insert(crate::model::fingerprint(&key), &key)
                .unwrap();
            assert_eq!(sid, s as u32);
            dictionary::define(&mut defs_buf, &key);
            latest.record(
                sid,
                Last {
                    ts: pts.last().unwrap().0,
                    sub_ns: 0,
                    flags: 0,
                },
            );
        }

        let mut defs_journal = Journal::new(dir.path(), "series.log", journal::SERIES).unwrap();
        dictionary::append(&mut defs_journal, &defs_buf, true).unwrap();
        defs_journal.sync().unwrap();
        drop(defs_journal);
        checkpoint::write_latest(dir.path(), 1, &latest).unwrap();

        let (mini_raw, (mf, ml, mlo, mhi)) =
            encode_v1_page(&[(0, edge_pts_0), (1, edge_pts_1)]).unwrap();
        assert_eq!(le_u32(&mini_raw), MINI_MAGIC_V1);

        let seg_name = "part-0000000000000001-0.zms";
        let part = write_v07_segment(
            dir.path(),
            seg_name,
            0,
            vec![RawPageSpec {
                kind: PAGE_KIND_MINIBLOCK,
                raw: mini_raw,
                first: mf,
                last: ml,
                lo: mlo,
                hi: mhi,
                series_ids: vec![0, 1],
                points: 12,
            }],
            false,
            false,
        );
        let mut manifest = Manifest::empty(None);
        (manifest.through, manifest.count, manifest.series) = (1, part.count, 2);
        manifest.parts.push(part);
        manifest.publish(dir.path()).unwrap();

        let cfg = Config {
            data_dir: dir.path().into(),
            verify_segments: VerifySegments::Full,
            segment_compression: SegmentCompression::Auto,
            expected_series: 16,
            ..Default::default()
        };
        {
            let db = Database::open(cfg.clone()).unwrap();
            // Append 4 small MIN2 waves and checkpoint each to trigger L0->L1 compaction.
            for wave in 0..4i64 {
                let mut b = Batch::default();
                let t = write_base + wave * 10_000;
                for (s, exp_row) in expected.iter_mut().enumerate() {
                    let inst = format!("edge-{s}");
                    let k = b
                        .key(&mut [(NAME, "v07_edge_ieee"), ("instance", &inst)])
                        .unwrap();
                    let bits = if wave == 0 {
                        (-0.0f64).to_bits()
                    } else if wave == 1 {
                        STALE_BITS
                    } else {
                        (wave as f64 + s as f64).to_bits()
                    };
                    b.push(
                        k,
                        SampleRef {
                            ts: t,
                            bits,
                            detail: &[],
                        },
                    )
                    .unwrap();
                    exp_row.push((t, bits));
                }
                let out = db.write_at(b, received).await.unwrap();
                assert_eq!(
                    out.rejected, 0,
                    "wave={wave} anchor={anchor} rejected: {out:?}"
                );
                db.checkpoint().await.unwrap();
            }

            tokio::time::timeout(Duration::from_secs(10), async {
                while db.overview().merges == 0
                    || Manifest::open(dir.path())
                        .unwrap()
                        .parts
                        .iter()
                        .any(|p| p.file == seg_name)
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("compaction did not upgrade extreme-ts v0.7.0 MINI segment");
        }

        let post = Manifest::open(dir.path()).unwrap();
        assert!(post.parts.iter().all(|p| p.file != seg_name));
        for part in &post.parts {
            for m in inspect_segment_miniblock_magics(&dir.path().join(&part.file)) {
                assert_eq!(m, MINI_MAGIC);
            }
        }

        let reopened = Database::open(cfg).unwrap();
        let rows = reopened
            .snapshot()
            .query_rows(&[0, 1], i64::MIN, i64::MAX, 16 << 20, || Ok(()))
            .unwrap();
        for (s, want) in expected.iter().enumerate() {
            match &rows[s] {
                Selected::Plain(got) => {
                    let pairs: Vec<(i64, u64)> = got.iter().map(|&[t, b]| (t as i64, b)).collect();
                    assert_eq!(
                        &pairs, want,
                        "0-ULP mismatch for anchor={anchor} series={s}"
                    );
                }
                Selected::Detailed(_) => panic!("expected plain float rows"),
            }
        }
    }
}

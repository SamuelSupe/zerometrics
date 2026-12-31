use super::*;
use crate::kernel::{self, write};

#[test]
fn fresh_excludes_equal_older_and_precise_rows_in_every_lane() {
    let plain = Last::from_sample(SampleRef::float(-2, 1.));
    let mut latest = vec![plain; 519];
    assert!(write::fresh(&latest, -1));
    for i in 0..latest.len() {
        for bad in [
            Last { ts: -1, ..plain },
            Last {
                ts: i64::MAX,
                ..plain
            },
            Last {
                flags: DELTA.into(),
                ..plain
            },
            Last { sub_ns: 1, ..plain },
        ] {
            latest[i] = bad;
            assert!(!write::fresh(&latest, -1), "lane {i} {bad:?}");
        }
        latest[i] = plain;
    }
}

#[test]
fn gathered_prefix_preserves_wal_bytes_and_stops_on_first_exception() {
    let mut cat = Catalog::default();
    let mut batch = Batch::default();
    for i in 0..=wal::MAX_RUN {
        let key = batch
            .key(&mut [(NAME, "sample"), ("id", &i.to_string())])
            .unwrap();
        if i != wal::MAX_RUN {
            cat.insert(key.hash, batch.key_bytes(key)).unwrap();
        }
        batch
            .push(key, SampleRef::float(-77, 2048. + (i % 300) as f64))
            .unwrap();
    }
    let mut latest = vec![Last::default(); wal::MAX_RUN];
    let timed = batch.points[0].key;
    batch.push_timed(timed, -77, 3., 0, 1, 0, &[]).unwrap();
    batch.resolve(&cat);
    let mut words = vec![];
    for n in [16, 17, 99, 100, 101, 257, 4096] {
        let mask = write::gather(&batch.points[..n], 0, -77, &mut words);
        assert_eq!(words.len(), n);
        assert_eq!(mask, kernel::variation(&words));
        let mut replica = vec![];
        assert!(write::replica_gather(
            &batch.points[..n],
            0,
            -77,
            &latest,
            &mut replica
        ));
        assert_eq!(replica, words);
        let mut scalar = wal::Encoder::default();
        let mut run = wal::Encoder::default();
        for (i, p) in batch.points[..n].iter().enumerate() {
            scalar.push(i as u32, batch.sample(p), false);
        }
        run.push_run(0, -77, &words, mask);
        assert_eq!(scalar.frame(), run.frame());
    }
    for i in 0..207 {
        let old = batch.points[i];
        for stale in [
            Last {
                ts: -77,
                ..Last::default()
            },
            Last {
                ts: i64::MAX,
                ..Last::default()
            },
            Last {
                flags: DELTA.into(),
                ..Last::default()
            },
            Last {
                sub_ns: 1,
                ..Last::default()
            },
        ] {
            latest[i] = stale;
            assert!(!write::replica_gather(
                &batch.points[..207],
                0,
                -77,
                &latest,
                &mut words
            ));
            assert_eq!(words.len(), 207);
        }
        let mut bad_time = old;
        bad_time.ts += 1;
        let mut bad_detail = *batch.points.last().unwrap();
        bad_detail.key = old.key;
        for bad in [
            batch.points[i + 1],
            batch.points[wal::MAX_RUN],
            bad_time,
            bad_detail,
        ] {
            batch.points[i] = bad;
            let mask = write::gather(&batch.points[..207], 0, -77, &mut words);
            assert_eq!(words.len(), i);
            // Stale metadata at the first invalid point is outside the prefix.
            let mut replica = vec![u64::MAX; 251];
            assert!(write::replica_gather(
                &batch.points[..207],
                0,
                -77,
                &latest,
                &mut replica
            ));
            assert_eq!(replica, words);
            if i != 0 {
                assert_eq!(mask, kernel::variation(&words));
            }
        }
        batch.points[i] = old;
        latest[i] = Last::default();
    }
}

#[test]
fn replicated_runs_keep_exact_bits_and_retry_conflicts_without_partial_apply() -> Result<()> {
    use replica::{Replica, Shared};
    let dir = tempfile::tempdir()?;
    let cfg = config(&dir);
    let shared = Shared::new(
        1,
        object::Pool::new(&cfg.platform, "runs", dir.path()),
        Arc::new(replica::NoopWindows),
    );
    let mut db = Replica::open(cfg, &shared, dir.path(), true)?;
    let n = wal::MAX_RUN + 19;
    let mut seed = Batch::default();
    for i in 0..n {
        let key = seed.key(&mut [(NAME, "run"), ("id", &i.to_string())])?;
        seed.push(key, SampleRef::float(10, 0.0))?;
    }
    assert_eq!(db.commit(seed, 30)?.0.inserted, n);
    let first = 2;
    let ids: Vec<u32> = (first..n as u32).collect();
    let bits = |id: u32| match id % 5 {
        0 => kernel::STALE_BITS,
        1 => (-0.0f64).to_bits(),
        2 => u64::MAX,
        3 => 1,
        _ => (id as f64).to_bits(),
    };
    let mut batch = Batch::default();
    let mut submit = |ts, conflict| {
        batch.replace_resolved(
            ids.iter()
                .map(|&id| (id, ts, bits(id) ^ u64::from(conflict == Some(id)))),
        );
        db.commit(&mut batch, 30).map(|(outcome, _)| outcome)
    };
    let rows = ids.len();
    let first_run = submit(30, None)?;
    assert_eq!((first_run.inserted, first_run.floats), (rows, rows));
    let retry = submit(30, Some(first + 100))?;
    assert_eq!(
        (retry.inserted, retry.duplicate, retry.rejected),
        (0, rows - 1, 1)
    );
    let late = submit(20, None)?;
    assert_eq!((late.inserted, late.late), (rows, rows));
    assert_eq!(submit(30, None)?.duplicate, rows);
    assert_eq!(db.points(), (n + 2 * rows) as u64);
    let samples = db.snapshot(30).raw(&ids, 10, 30)?;
    for (row, id) in samples.iter().zip(ids) {
        let got: Vec<_> = row.iter().map(|p| (p.ts, p.bits)).collect();
        assert_eq!(got, [(10, 0), (20, bits(id)), (30, bits(id))]);
    }
    Ok(())
}

#[test]
fn run_links_cross_page_and_keep_snapshot_cutoffs() {
    let mut head = Head::new();
    let n = 4093;
    let mut words = vec![0; n];
    let mut latest = vec![Last::default(); n + 2];
    for t in 0..20i64 {
        for (i, v) in words.iter_mut().enumerate() {
            *v = ((t as u64) << 40) | i as u64;
        }
        head.append_run(1, t, &words, &mut latest[1..=n]);
        assert!(
            latest[1..=n]
                .iter()
                .all(|l| *l == Last::from_sample(SampleRef::float(t, 0.)))
        );
        assert_eq!(
            (latest[0], latest[n + 1]),
            (Last::default(), Last::default())
        );
    }
    assert_eq!(
        (head.min, head.max, head.len(), head.late),
        (0, 19, n * 20, 0)
    );
    for i in 0..n {
        let mut out = vec![];
        head.collect(i as u32 + 1, 16 * n + 49, 0, 30, &mut out);
        assert_eq!(out.len(), 16 + usize::from(i < 49));
        for (t, p) in out.iter().enumerate() {
            assert_eq!((p.ts, p.bits), (t as i64, ((t as u64) << 40) | i as u64));
        }
    }
}

#[cfg(zero_native)]
#[test]
fn fused_checkpoint_matches_streaming_encoder_and_rejects_internal_gaps() {
    let mut points: Vec<_> = (0..8192)
        .map(|i| SampleRef::float(-9000 + 3 * i, (i % 987) as f64))
        .collect();
    points[100].bits = kernel::STALE_BITS;
    let mut words = vec![];
    for len in [16, 17, 127, 128, 129, 131, 8192] {
        let (mut fast, mut slow) = (vec![], vec![]);
        assert!(codec::try_regular(&points[..len], &mut fast, &mut words));
        codec::encode(&points[..len], &mut slow, &mut words).unwrap();
        assert_eq!(fast, slow);
    }
    for i in [0, 1, 2, 126, 127, 128, 129, 255, 256, 257, 258] {
        points[i].ts += 1;
        assert!(write::regular(&points[..259], &mut words).is_none());
        points[i].ts -= 1;
    }
}

//! Deterministic shrinking property tests (`zm_core::prop::check`) and executable formal
//! state-machine model checkers (`C1`–`C10`) covering Bugs #1–#7, #9–#10, #14–#15 and Cliff #1.
use super::{
    archive::Backup,
    client::{AUTHORITY_TTL, Client},
    config::{
        Access, Deployment, Insert, Node, Placement, Policy, Resources, Select, Shard, Transport,
    },
    insert::confirmed,
    merge,
    publication::cutover_fence_wait,
    ring::{Loads, Range, Ring, Route, Spare, Transition, WriteMode},
    routing,
    rpc::Network,
    snapshot::Images,
    volume::{
        Mount, Volume,
        maintenance::{PurgeCheck, poll_purge_check},
        wal::{
            CUT, END, OWNED, OwnedDelta, RECOVER, SegGroup, Wal, WalRecord, apply_owned,
            encode_frame, pack, seg_filename, unpack,
        },
    },
    wire::{
        self, Command, Digest, Health, Id, Image, Load, Order, Reply, Scan, ScanResult, Source,
    },
};
use crate::{
    model::{Batch, NAME, Point, SampleRef},
    storage::{
        Outcome, SelectionLimit,
        object::{Header as ObjHeader, Intent, Operation, Reference},
    },
    tenant::{
        Identity, Platform, Tenant, TenantId,
        auth::{Action, Grant},
    },
};
use anyhow::{Result, ensure};
use redb::{Database, Durability, ReadableDatabase, ReadableTable};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
};
use tokio::time::Instant;
use zm_core::prop::{Rng, check, shrink_u64, shrink_vec};

fn tid(n: u64) -> TenantId {
    n.to_string().parse().unwrap()
}

fn make_op_register(tenant: TenantId, shard: Shard, digest: Digest) -> Operation {
    let header = ObjHeader {
        format: 3,
        identity: Identity {
            cluster: "c1".into(),
            tenant,
            shard,
            dictionary: 1,
        },
        tier: "raw".into(),
        policy: 1,
        binding: "s3".into(),
        binding_version: 1,
        generation: 1,
        upload: [1; 16],
        step: 60_000,
        first: 0,
        last: 60_000,
        contributions: false,
    };
    let intent = Intent {
        object: Reference {
            header,
            digest,
            index: [2; 32],
            offset: 0,
            size: 1024,
        },
        sources: vec![],
        auth_epoch: 1,
        expected_generation: 1,
        sealed_at: 1000,
        replacing: None,
    };
    serde_json::from_value(serde_json::json!({
        "tenant": tenant, "auth_epoch": 1, "at": 1000, "kind": { "Begin": intent }
    }))
    .unwrap()
}

fn make_op_forget(tenant: TenantId, digest: Digest) -> Operation {
    serde_json::from_value(serde_json::json!({
        "tenant": tenant, "auth_epoch": 1, "at": 1000, "kind": { "Forget": digest }
    }))
    .unwrap()
}

fn make_grant(tenant: TenantId, action: Action, until: i64) -> Grant {
    Grant {
        ingress: 1,
        actor: [7; 32],
        delegate: None,
        tenant,
        auth_epoch: 1,
        policy_version: 1,
        dictionary: 1,
        request: [9; 16],
        until,
        action,
    }
}

fn make_test_deployment(
    shards: Shard,
    query_result_cache: bool,
    skew_ms: u64,
    issued_at: i64,
    valid_until: i64,
) -> Deployment {
    let mut storage = Vec::new();
    for i in 0..3u32 {
        storage.push(Node {
            id: format!("store-{i}"),
            zone: format!("z{i}"),
            rpc: format!("127.0.0.{}:910{i}", i + 1),
            dns_srv: None,
            weight: 100,
            volume_id: format!("{:032x}", (i + 1) as u128),
            object_stores: BTreeMap::new(),
            data_dir: PathBuf::from(format!("/var/lib/zm/s{i}")),
            standby: false,
            capacity_bytes: None,
        });
    }
    let mk_tenant = |n: u64| Tenant {
        ha: None,
        id: tid(n),
        name: format!("t{n}"),
        state: Default::default(),
        placement_id: String::new(),
        storage_binding: None,
        storage_binding_version: None,
        retention_hold: false,
        quotas: Default::default(),
        policy: Default::default(),
    };
    let platform = Platform {
        tenants: vec![mk_tenant(101), mk_tenant(202)],
        ..Default::default()
    };
    let mut access = BTreeMap::new();
    access.insert(tid(101), Access::default());
    access.insert(tid(202), Access::default());
    let res = Resources {
        query_result_cache,
        max_clock_skew_ms: skew_ms,
        ..Default::default()
    };
    Deployment {
        platform,
        cluster_id: "prop-cluster".into(),
        routing_version: super::config::VERSION,
        restore_from: None,
        generation: 1,
        parent_digest: String::new(),
        issued_at,
        valid_until,
        digest: [0x42; 32],
        previous: BTreeMap::new(),
        previous_ranges: None,
        coverage_digest: None,
        quota_strategy: Default::default(),
        burst_percent: 25,
        instance_hosts: BTreeMap::new(),
        access,
        revoked_subjects: BTreeSet::new(),
        jwt_keys: BTreeMap::new(),
        blocked: BTreeSet::new(),
        write_mode: WriteMode::Quorum,
        indexed_log: true,
        grouped_log: true,
        initial_shards: shards,
        shard_count: shards,
        replication_factor: 3,
        placement: Placement {
            distinct_hosts: true,
            distinct_zones: 3,
        },
        storage,
        ingest: Insert {
            replicas: 1,
            http_addr: "127.0.0.1:9001".parse::<SocketAddr>().unwrap(),
            grpc_addr: "127.0.0.1:9002".parse::<SocketAddr>().unwrap(),
        },
        query: Select {
            replicas: 1,
            http_addr: "127.0.0.1:9003".parse::<SocketAddr>().unwrap(),
            require_complete: true,
            max_samples: 50_000_000,
            query_memory_mib: 64,
            query_max_series: 100_000,
        },
        policy: Policy::default(),
        transport: Transport {
            mutual_tls: true,
            identity_dir: PathBuf::from("/tmp/none"),
            clients: vec!["insert-0".into(), "select-0".into()],
            management: BTreeMap::new(),
        },
        resources: res,
    }
}

// ============================================================================
// C2a & Bug #1: Segmented WAL + WAL.redb OWNED Crash-and-Reconciliation Model
// ============================================================================
#[derive(Clone, Debug)]
enum OwnedOp {
    Register {
        slot: Shard,
        tenant: u64,
        dig: u8,
        crash_before_redb: bool,
    },
    Forget {
        slot: Shard,
        tenant: u64,
        dig: u8,
        crash_before_redb: bool,
    },
    ClearTenant {
        slot: Shard,
        tenant: u64,
        crash_before_redb: bool,
    },
    Checkpoint {
        slot: Shard,
    },
}

#[test]
fn prop_c2_bug1_wal_owned_reconcile_crash_model() {
    let _io = super::io_test::lock();
    let make_op = |r: &mut Rng| -> OwnedOp {
        let slot = r.next_usize(3) as Shard;
        let tenant = [101u64, 202][r.next_usize(2)];
        let dig = (r.next_usize(4) + 1) as u8;
        let crash = r.bool();
        match r.next_usize(7) {
            0..=2 => OwnedOp::Register {
                slot,
                tenant,
                dig,
                crash_before_redb: crash,
            },
            3..=4 => OwnedOp::Forget {
                slot,
                tenant,
                dig,
                crash_before_redb: crash,
            },
            5 => OwnedOp::ClearTenant {
                slot,
                tenant,
                crash_before_redb: crash,
            },
            _ => OwnedOp::Checkpoint { slot },
        }
    };
    check(
        "c2_bug1_wal_owned_reconcile",
        48,
        |r| {
            let n = 1 + r.next_usize(14);
            let skip_recovering = r.bool();
            (
                (0..n).map(|_| make_op(r)).collect::<Vec<_>>(),
                skip_recovering,
            )
        },
        |(ops, skip)| {
            shrink_vec(ops, |_| vec![])
                .into_iter()
                .map(|v| (v, *skip))
                .collect()
        },
        |(ops, skip_recovering)| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let now_s = super::wall_ms().div_euclid(1000);
            let cfg = Arc::new(make_test_deployment(
                4,
                false,
                2000,
                now_s - 60,
                now_s + 3600,
            ));
            let node = cfg.storage[0].number();
            let net_init = Network::for_test(cfg.clone(), "store-0".into())?;
            let (wal_init, _) = Wal::open(dir.path(), &net_init, node, Mount::Initialize, 1)?;
            drop(wal_init);

            let wal_dir = dir.path().join("wal");
            let db = Database::open(dir.path().join("WAL.redb"))?;
            let mut g = SegGroup::open(
                wal_dir.clone(),
                0,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[0, 1, 2, 3],
                false,
            )?
            .0;
            let mut next_idx = BTreeMap::<Shard, u64>::new();
            let mut expected = BTreeSet::<(Shard, u64, Digest)>::new();

            if *skip_recovering {
                let dig = [0xEE; 32];
                let cmd = Command::Archive(Box::new(make_op_register(tid(101), 3, dig)));
                let frame = encode_frame(&[WalRecord {
                    slot: 3,
                    first_index: 1,
                    last_index: 1,
                    commands: vec![cmd],
                }])?;
                let a = g.ensure_active()?;
                a.file.write_all(&frame)?;
                a.len += frame.len() as u64;
                let mut tx = db.begin_write()?;
                tx.set_durability(Durability::Immediate)?;
                tx.open_table(RECOVER)?.insert(3u32, 1u8)?;
                tx.commit()?;
            }

            for op in ops {
                match *op {
                    OwnedOp::Checkpoint { slot } => {
                        let cur = next_idx.get(&slot).copied().unwrap_or(0);
                        if cur > 0 {
                            let img = Image {
                                shard: slot,
                                index: cur,
                                hash: [0; 32],
                                size: 0,
                            };
                            let mut tx = db.begin_write()?;
                            tx.set_durability(Durability::Immediate)?;
                            {
                                let mut tbl = tx.open_table(OWNED)?;
                                tbl.retain_in(
                                    (slot, 0u64, &[][..])..=(slot, u64::MAX, &[255u8; 32][..]),
                                    |_, _| false,
                                )?;
                                for &(s, t, d) in &expected {
                                    if s == slot {
                                        let r = make_op_register(tid(t), s, d)
                                            .registering()
                                            .unwrap()
                                            .clone();
                                        let packed = pack(&r)?;
                                        tbl.insert((s, t, d.as_slice()), packed.as_slice())?;
                                    }
                                }
                                tx.open_table(CUT)?.insert(slot, pack(&img)?.as_slice())?;
                            }
                            tx.commit()?;
                            g.seal_active()?;
                        }
                    }
                    OwnedOp::Register {
                        slot,
                        tenant,
                        dig,
                        crash_before_redb,
                    } => {
                        let idx = {
                            let e = next_idx.entry(slot).or_insert(0);
                            *e += 1;
                            *e
                        };
                        let digest = [dig; 32];
                        let op_val = make_op_register(tid(tenant), slot, digest);
                        let r = op_val.registering().unwrap().clone();
                        let cmd = Command::Archive(Box::new(op_val));
                        let frame = encode_frame(&[WalRecord {
                            slot,
                            first_index: idx,
                            last_index: idx,
                            commands: vec![cmd],
                        }])?;
                        let a = g.ensure_active()?;
                        a.file.write_all(&frame)?;
                        a.len += frame.len() as u64;
                        expected.insert((slot, tenant, digest));
                        if !crash_before_redb {
                            let mut tx = db.begin_write()?;
                            tx.set_durability(Durability::Immediate)?;
                            let mut tbl = tx.open_table(OWNED)?;
                            apply_owned(
                                &mut tbl,
                                &[(slot, idx, OwnedDelta::Insert(tid(tenant), Box::new(r)))],
                                None,
                            )?;
                            drop(tbl);
                            tx.commit()?;
                        }
                    }
                    OwnedOp::Forget {
                        slot,
                        tenant,
                        dig,
                        crash_before_redb,
                    } => {
                        let idx = {
                            let e = next_idx.entry(slot).or_insert(0);
                            *e += 1;
                            *e
                        };
                        let digest = [dig; 32];
                        let cmd = Command::Archive(Box::new(make_op_forget(tid(tenant), digest)));
                        let frame = encode_frame(&[WalRecord {
                            slot,
                            first_index: idx,
                            last_index: idx,
                            commands: vec![cmd],
                        }])?;
                        let a = g.ensure_active()?;
                        a.file.write_all(&frame)?;
                        a.len += frame.len() as u64;
                        expected.remove(&(slot, tenant, digest));
                        if !crash_before_redb {
                            let mut tx = db.begin_write()?;
                            tx.set_durability(Durability::Immediate)?;
                            let mut tbl = tx.open_table(OWNED)?;
                            apply_owned(
                                &mut tbl,
                                &[(slot, idx, OwnedDelta::Remove(tid(tenant), digest))],
                                None,
                            )?;
                            drop(tbl);
                            tx.commit()?;
                        }
                    }
                    OwnedOp::ClearTenant {
                        slot,
                        tenant,
                        crash_before_redb,
                    } => {
                        let idx = {
                            let e = next_idx.entry(slot).or_insert(0);
                            *e += 1;
                            *e
                        };
                        let cmd = Command::ClearTenant {
                            tenant: tid(tenant),
                            epoch: 1,
                            through: idx,
                        };
                        let frame = encode_frame(&[WalRecord {
                            slot,
                            first_index: idx,
                            last_index: idx,
                            commands: vec![cmd],
                        }])?;
                        let a = g.ensure_active()?;
                        a.file.write_all(&frame)?;
                        a.len += frame.len() as u64;
                        expected.retain(|&(s, t, _)| !(s == slot && t == tenant));
                        if !crash_before_redb {
                            let mut tx = db.begin_write()?;
                            tx.set_durability(Durability::Immediate)?;
                            let mut tbl = tx.open_table(OWNED)?;
                            apply_owned(
                                &mut tbl,
                                &[(slot, idx, OwnedDelta::Clear(tid(tenant)))],
                                None,
                            )?;
                            drop(tbl);
                            tx.commit()?;
                        }
                    }
                }
            }
            drop((g, db));

            // Exercise REAL Wal::open twice to prove both crash-reconciliation AND idempotency (BUG-01b)!
            for _ in 0..2 {
                let net_reopen = Network::for_test(cfg.clone(), "store-0".into())?;
                let (wal, _) = Wal::open(dir.path(), &net_reopen, node, Mount::Existing, 1)?;
                let dmg = wal.damaged()?;
                ensure!(
                    if *skip_recovering {
                        dmg == BTreeSet::from([3])
                    } else {
                        dmg.is_empty()
                    },
                    "unexpected WAL corruption: {dmg:?}"
                );
                drop(wal);

                let db = Database::open(dir.path().join("WAL.redb"))?;
                let rtx = db.begin_read()?;
                let mut actual = BTreeSet::new();
                for row in rtx.open_table(OWNED)?.iter()? {
                    let (k, v) = row?;
                    let (s, t, h) = k.value();
                    let r: Reference = unpack(v.value())?;
                    ensure!(r.digest.as_slice() == h, "OWNED value digest mismatch");
                    actual.insert((s, t, r.digest));
                }
                ensure!(
                    actual == expected,
                    "Wal::open OWNED mismatch after crash recovery: actual={actual:?} expected={expected:?}"
                );
            }
            Ok(())
        },
    );
}

// ============================================================================
// C2b & Bug #2: Segmented WAL Mid-File vs EOF vs Sealed CRC Corruption Model
// ============================================================================
#[derive(Clone, Debug)]
enum WalFault {
    TruncatedEof { tail_bytes: u8 },
    ZeroedEof { zeros: u8 },
    MidFilePayloadFlip { frame_idx: usize, xor: u8 },
    MidFileLenFlip { frame_idx: usize },
    SyncLastFrameFlip { xor: u8 },
    SealedSegCorrupt { header_corrupt: bool, xor: u8 },
}

#[test]
fn prop_c2_bug2_wal_midfile_and_sealed_crc_quarantine() {
    let _io = super::io_test::lock();
    check(
        "c2_bug2_wal_corruption_quarantine",
        64,
        |r| {
            let frames = 2 + r.next_usize(4);
            let async_mode = r.bool();
            let xor = (1 + r.next_usize(254)) as u8;
            let fault = match r.next_usize(6) {
                0 => WalFault::TruncatedEof {
                    tail_bytes: (1 + r.next_usize(20)) as u8,
                },
                1 => WalFault::ZeroedEof {
                    zeros: (16 + r.next_usize(32)) as u8,
                },
                2 => WalFault::MidFilePayloadFlip {
                    frame_idx: r.next_usize(frames - 1),
                    xor,
                },
                3 => WalFault::MidFileLenFlip {
                    frame_idx: r.next_usize(frames - 1),
                },
                4 => WalFault::SyncLastFrameFlip { xor },
                _ => WalFault::SealedSegCorrupt {
                    header_corrupt: r.bool(),
                    xor,
                },
            };
            (frames, async_mode, fault)
        },
        |&(frames, async_mode, ref fault)| {
            let mut out = vec![];
            if frames > 2 {
                let f2 = match fault {
                    WalFault::MidFilePayloadFlip { xor, .. } => WalFault::MidFilePayloadFlip {
                        frame_idx: 0,
                        xor: *xor,
                    },
                    WalFault::MidFileLenFlip { .. } => WalFault::MidFileLenFlip { frame_idx: 0 },
                    other => other.clone(),
                };
                out.push((2, async_mode, f2));
            }
            if async_mode {
                out.push((frames, false, fault.clone()));
            }
            out
        },
        |&(frames, async_mode, ref fault)| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let wal_dir = dir.path().join("wal");
            fs::create_dir_all(&wal_dir)?;
            let mut g = SegGroup::open(
                wal_dir.clone(),
                0,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[0, 2],
                async_mode,
            )?
            .0;
            let mut offsets = Vec::new();
            let mut seq = 1u64;

            if matches!(fault, WalFault::SealedSegCorrupt { .. }) {
                let f1 = encode_frame(&[WalRecord {
                    slot: 0,
                    first_index: 1,
                    last_index: 1,
                    commands: vec![Command::Maintenance {
                        tenant: tid(101),
                        at: 100,
                        expiry_limit: 200,
                    }],
                }])?;
                let a = g.ensure_active()?;
                a.file.write_all(&f1)?;
                a.len += f1.len() as u64;
                g.seal_active()?;
                seq = 2;
            }
            for i in 0..frames {
                let idx = seq + i as u64;
                let frame = encode_frame(&[WalRecord {
                    slot: 0,
                    first_index: idx,
                    last_index: idx,
                    commands: vec![Command::Maintenance {
                        tenant: tid(101),
                        at: idx as i64 * 10,
                        expiry_limit: 500,
                    }],
                }])?;
                let a = g.ensure_active()?;
                let off = a.len as usize;
                a.file.write_all(&frame)?;
                a.len += frame.len() as u64;
                offsets.push((off, frame.len()));
            }
            let last_seq = g.ensure_active()?.seq;
            drop(g);
            let seg_last = wal_dir.join(seg_filename(0, last_seq));
            let orig_len = fs::metadata(&seg_last)?.len();

            match fault {
                WalFault::TruncatedEof { tail_bytes } => {
                    let mut f = OpenOptions::new().append(true).open(&seg_last)?;
                    let mut junk = Vec::new();
                    junk.extend_from_slice(&0x5A4D_5736u32.to_le_bytes()); // FRAME_MAGIC (LE)
                    junk.extend_from_slice(&255u32.to_le_bytes()); // incomplete payload length > tail_bytes
                    junk.resize(*tail_bytes as usize, 0x33);
                    f.write_all(&junk)?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        async_mode,
                    )?;
                    ensure!(
                        reopened.corrupt_slots.is_empty(),
                        "valid truncated EOF must not quarantine"
                    );
                    let mut cnt = 0;
                    reopened.replay(0, 0, frames as u64, |_| {
                        cnt += 1;
                        Ok(())
                    })?;
                    ensure!(cnt == frames, "truncated EOF lost ACKed frames");
                }
                WalFault::ZeroedEof { zeros } => {
                    OpenOptions::new()
                        .append(true)
                        .open(&seg_last)?
                        .write_all(&vec![0u8; *zeros as usize])?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        async_mode,
                    )?;
                    ensure!(
                        reopened.corrupt_slots.is_empty(),
                        "zeroed EOF tail must not quarantine"
                    );
                    let mut cnt = 0;
                    reopened.replay(0, 0, frames as u64, |_| {
                        cnt += 1;
                        Ok(())
                    })?;
                    ensure!(cnt == frames, "zeroed EOF lost ACKed frames");
                }
                WalFault::MidFilePayloadFlip { frame_idx, xor } => {
                    let (off, flen) = offsets[*frame_idx];
                    let mut raw = fs::read(&seg_last)?;
                    raw[off + flen - 1] ^= *xor;
                    fs::write(&seg_last, &raw)?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        async_mode,
                    )?;
                    // Bug #2: MUST quarantine affected slots and MUST NOT silently truncate away subsequent frames!
                    ensure!(
                        reopened.corrupt_slots.contains(&0),
                        "mid-file CRC flip must quarantine slot 0"
                    );
                    ensure!(
                        fs::metadata(&seg_last)?.len() == orig_len,
                        "mid-file corruption must NOT truncate ACKed tail"
                    );
                    ensure!(
                        reopened.replay(0, 0, frames as u64, |_| Ok(())).is_err(),
                        "quarantined slot must refuse replay"
                    );
                }
                WalFault::MidFileLenFlip { frame_idx } => {
                    let (off, _) = offsets[*frame_idx];
                    let mut raw = fs::read(&seg_last)?;
                    // Bit-flip Frame 1's `len` header so `pos + fl > file_len` (`<= MAX_FRAME`)
                    // while intact ACKed Frame 2 sits right after it in the active segment.
                    let fake_len = ((orig_len - off as u64) as u32).saturating_add(64);
                    raw[off + 4..off + 8].copy_from_slice(&fake_len.to_le_bytes());
                    fs::write(&seg_last, &raw)?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        async_mode,
                    )?;
                    ensure!(
                        reopened.corrupt_slots.contains(&0),
                        "mid-file len flip must quarantine slot 0"
                    );
                    ensure!(
                        fs::metadata(&seg_last)?.len() == orig_len,
                        "mid-file len flip must NOT truncate intact ACKed following frames"
                    );
                    ensure!(
                        reopened.replay(0, 0, frames as u64, |_| Ok(())).is_err(),
                        "quarantined slot must refuse replay"
                    );
                }
                WalFault::SyncLastFrameFlip { xor } => {
                    let (off, flen) = *offsets.last().unwrap();
                    let mut raw = fs::read(&seg_last)?;
                    raw[off + flen - 1] ^= *xor;
                    fs::write(&seg_last, &raw)?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        false,
                    )?;
                    ensure!(
                        reopened.corrupt_slots.contains(&0),
                        "Sync full-frame CRC flip must quarantine slot 0"
                    );
                    ensure!(
                        fs::metadata(&seg_last)?.len() == orig_len,
                        "Sync full-frame corruption must NOT silently truncate"
                    );
                }
                WalFault::SealedSegCorrupt {
                    header_corrupt,
                    xor,
                } => {
                    let seg1 = wal_dir.join(seg_filename(0, 1));
                    let mut raw = fs::read(&seg1)?;
                    if *header_corrupt {
                        raw[0] ^= *xor;
                    } else {
                        *raw.last_mut().unwrap() ^= *xor;
                    }
                    fs::write(&seg1, &raw)?;
                    let (reopened, _) = SegGroup::open(
                        wal_dir,
                        0,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[0, 2],
                        async_mode,
                    )?;
                    ensure!(
                        reopened.corrupt_slots.contains(&0) && reopened.corrupt_slots.contains(&2),
                        "sealed corruption must quarantine group slots without crashing open"
                    );
                }
            }
            Ok(())
        },
    );
}

// ============================================================================
// C9 & Bug #3 + Bug #5: Corrupt Snapshot Quarantine & Concurrent PinGuard GC
// ============================================================================
#[test]
fn prop_c9_bug3_and_bug5_snapshot_quarantine_and_concurrent_pin_gc() {
    let _io = super::io_test::lock();
    check(
        "c9_bug3_bug5_snapshot_gc",
        32,
        |r| {
            let healthy = 1 + r.next_usize(4);
            let corrupt = 1 + r.next_usize(3);
            let pinned = 1 + r.next_usize(3);
            let stale = 1 + r.next_usize(4);
            (healthy, corrupt, pinned, stale)
        },
        |&(h, c, p, s)| {
            let mut out = vec![];
            if h > 1 {
                out.push((1, c, p, s));
            }
            if c > 1 {
                out.push((h, 1, p, s));
            }
            if p > 1 {
                out.push((h, c, 1, s));
            }
            if s > 1 {
                out.push((h, c, p, 1));
            }
            out
        },
        |&(healthy, corrupt, pinned, stale)| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let now = super::wall_ms() / 1000;
            let cfg = Arc::new(make_test_deployment(4, false, 2000, now - 60, now + 3600));
            let images = Images::new_for_test(dir.path(), cfg)?;

            let mut protected = Vec::new();
            let mut live_blobs = Vec::new();
            for i in 0..healthy {
                let bdig = wire::sha256(format!("live-blob-{i}").as_bytes());
                fs::write(images.blob_path(&bdig), format!("live-{i}"))?;
                let (mdig, raw) = Images::valid_manifest_bytes(
                    i as Shard,
                    1,
                    vec![(tid(101), format!("{i:04}.zms"), bdig, 6)],
                )?;
                fs::write(images.path(&mdig), raw)?;
                protected.push(mdig);
                live_blobs.push(bdig);
            }
            // Bug #3: corrupt manifests on disk for quarantined slots (excluded from `protected` because `c.image = None` / `!c.damaged`).
            let mut corrupt_digs = Vec::new();
            for i in 0..corrupt {
                let cdig = wire::sha256(format!("corrupt-manifest-{i}").as_bytes());
                fs::write(images.path(&cdig), b"corrupt-garbage-bytes")?;
                corrupt_digs.push(cdig);
            }
            // Unreferenced stale manifests & blobs (must be reclaimed EVEN WHILE in-flight PinGuard is active — Bug #5!).
            let mut stale_blobs = Vec::new();
            for i in 0..stale {
                let sdig = wire::sha256(format!("stale-blob-{i}").as_bytes());
                fs::write(images.blob_path(&sdig), format!("stale-{i}"))?;
                stale_blobs.push(sdig);
            }
            // Bug #5: in-flight PinGuard pins blobs & manifests for an active checkpoint on another slot.
            let guard = images.begin_pin();
            let mut pinned_blobs = Vec::new();
            let mut pinned_manifests = Vec::new();
            for i in 0..pinned {
                let bdig = wire::sha256(format!("pin-blob-{i}").as_bytes());
                fs::write(images.blob_path(&bdig), format!("pin-{i}"))?;
                guard.pin(bdig, false);
                pinned_blobs.push(bdig);
                let (mdig, raw) = Images::valid_manifest_bytes(
                    3,
                    (i + 10) as u64,
                    vec![(tid(101), format!("p{i}.zms"), bdig, 5)],
                )?;
                fs::write(images.path(&mdig), raw)?;
                guard.pin(mdig, true);
                pinned_manifests.push(mdig);
            }

            // Reclaim while `guard` is active and corrupt manifests exist on disk (not in `protected`):
            images.reclaim(protected.clone())?;
            for d in &corrupt_digs {
                ensure!(
                    !images.path(d).exists(),
                    "quarantined corrupt manifest must be swept"
                );
            }
            for d in &stale_blobs {
                ensure!(
                    !images.blob_path(d).exists(),
                    "stale blob must be reclaimed despite active PinGuard"
                );
            }
            for d in &live_blobs {
                ensure!(
                    images.blob_path(d).exists(),
                    "healthy blob was erroneously deleted"
                );
            }
            for d in &pinned_blobs {
                ensure!(
                    images.blob_path(d).exists(),
                    "in-flight pinned blob was erroneously deleted"
                );
            }
            for d in &pinned_manifests {
                ensure!(
                    images.path(d).exists(),
                    "in-flight pinned manifest was erroneously deleted"
                );
            }

            // Contrast proof for Bug #3: if a corrupt manifest WERE still protected (not isolated), reclaim fails!
            let bad = wire::sha256(b"still-protected-corrupt");
            fs::write(images.path(&bad), b"corrupt")?;
            let mut with_bad = protected.clone();
            with_bad.push(bad);
            ensure!(
                images.reclaim(with_bad).is_err(),
                "corrupt protected manifest would crash-loop reclaim"
            );
            images.reclaim(protected.clone())?;

            // After dropping PinGuard, unreferenced in-flight manifests & blobs are reclaimed on next GC.
            drop(guard);
            images.reclaim(protected)?;
            for d in &pinned_manifests {
                ensure!(
                    !images.path(d).exists(),
                    "dropped pin manifest should be reclaimed"
                );
            }
            for d in &pinned_blobs {
                ensure!(
                    !images.blob_path(d).exists(),
                    "dropped pin blob should be reclaimed"
                );
            }

            // BUG-05b: Exercise REAL Volume::reclaim() while a cell has `cutting == true`!
            let vdir = tempfile::tempdir()?;
            let vcfg = Arc::new(make_test_deployment(2, false, 2000, now - 60, now + 3600));
            let node = vcfg.storage[0].number();
            let vnet = Network::for_test(vcfg.clone(), "store-0".into())?;
            let mut vol = Volume::open(vdir.path(), &vnet, node, Mount::Initialize)?;
            let vimgs = vol.handle().images.clone();
            let v_stale = wire::sha256(format!("vol-stale-{stale}").as_bytes());
            fs::write(vimgs.blob_path(&v_stale), b"stale-vol-blob")?;
            let v_guard = vimgs.begin_pin();
            let v_pin_blob = wire::sha256(format!("vol-pin-{pinned}").as_bytes());
            fs::write(vimgs.blob_path(&v_pin_blob), b"pinned-vol-blob")?;
            v_guard.pin(v_pin_blob, false);
            vol.test_set_cutting(0, true);
            vol.reclaim()?;
            ensure!(
                !vol.test_gc_pending(),
                "BUG-05b: Volume::reclaim stalled while cell(0).cutting == true!"
            );
            ensure!(
                !vimgs.blob_path(&v_stale).exists(),
                "BUG-05b: stale blob was not reclaimed by Volume::reclaim while cutting == true"
            );
            ensure!(
                vimgs.blob_path(&v_pin_blob).exists(),
                "BUG-05b: PinGuard-pinned blob was deleted while cutting == true"
            );
            drop(v_guard);
            vol.test_set_cutting(0, false);
            vol.reclaim()?;
            ensure!(
                !vimgs.blob_path(&v_pin_blob).exists(),
                "dropped PinGuard blob should be swept on next Volume::reclaim"
            );
            Ok(())
        },
    );
}

// ============================================================================
// C7 & Bug #4: GDPR Physical Erasure Across Shared WAL Segments
// ============================================================================
#[test]
fn prop_c7_bug4_gdpr_physical_erasure_shared_wal_segments() {
    let _io = super::io_test::lock();
    check(
        "c7_bug4_gdpr_shared_wal",
        48,
        |r| {
            let slots = 2 + r.next_usize(4);
            let rounds = 1 + r.next_usize(4);
            let purge_slot = r.next_usize(slots);
            (slots, rounds, purge_slot)
        },
        |&(slots, rounds, purge_slot)| {
            let mut out = vec![];
            if slots > 2 {
                out.push((2, rounds, purge_slot.min(1)));
            }
            if rounds > 1 {
                out.push((slots, 1, purge_slot));
            }
            out
        },
        |&(slots, rounds, purge_slot)| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let wal_dir = dir.path().join("wal");
            fs::create_dir_all(&wal_dir)?;
            let mut g = SegGroup::open(
                wal_dir.clone(),
                0,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[],
                false,
            )?
            .0;
            let mut idx_by_slot = BTreeMap::<Shard, u64>::new();
            for _ in 0..rounds {
                let mut recs = Vec::new();
                for s in 0..slots as Shard {
                    let next = {
                        let e = idx_by_slot.entry(s).or_insert(0);
                        *e += 1;
                        *e
                    };
                    recs.push(WalRecord {
                        slot: s,
                        first_index: next,
                        last_index: next,
                        commands: vec![Command::ClearTenant {
                            tenant: tid(101),
                            epoch: 1,
                            through: next,
                        }],
                    });
                }
                let frame = encode_frame(&recs)?;
                let a = g.ensure_active()?;
                a.file.write_all(&frame)?;
                a.len += frame.len() as u64;
                // Update in-memory metadata just like append_group via reopen:
            }
            drop(g);
            let mut g = SegGroup::open(
                wal_dir.clone(),
                0,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[],
                false,
            )?
            .0;
            let target = purge_slot as Shard;
            let cleared_at = idx_by_slot[&target];
            let mut cuts = BTreeMap::from([(target, cleared_at)]);
            g.rotate_if_contains(target)?;
            // Even after pruning target's own slot_index, co-located slots STILL pin the shared segment on disk!
            let dropped = g.reclaim_covered(&cuts, Some((target, cleared_at)))?;
            ensure!(
                dropped == 0,
                "segment with uncheckpointed peers must not unlink"
            );
            // Bug #4 invariant: has_prefix MUST remain true while physical segment holds rows <= cleared_at!
            ensure!(
                g.has_prefix(target, cleared_at),
                "GDPR physical_complete violation: segment still on disk!"
            );
            let pins = g.pinning_slots(target, cleared_at, &cuts);
            ensure!(
                pins.len() == slots - 1 && !pins.contains(&target),
                "pinning_slots must identify exact co-located slots"
            );

            // Advance checkpoints of all pinning slots one by one:
            for (i, peer) in pins.iter().enumerate() {
                cuts.insert(*peer, idx_by_slot[peer]);
                g.reclaim_covered(&cuts, Some((*peer, idx_by_slot[peer])))?;
                let all_done = i + 1 == pins.len();
                ensure!(
                    g.has_prefix(target, cleared_at) == !all_done,
                    "has_prefix must flip false iff ALL pinning slots checkpointed"
                );
            }
            // Physical verification: ZERO .log files remain on disk!
            let remaining: Vec<_> = fs::read_dir(&wal_dir)?.filter_map(|e| e.ok()).collect();
            ensure!(
                remaining.is_empty(),
                "shared WAL segment was not physically unlinked after all cuts"
            );

            // BUG-04c: Exercise REAL Volume::purge() verifying co-located pinning peer gets `requested = true`!
            let vdir = tempfile::tempdir()?;
            let now_s = super::wall_ms().div_euclid(1000);
            let v_shards = if slots >= 4 { 4 } else { 2 };
            let vcfg = Arc::new(make_test_deployment(
                v_shards,
                false,
                2000,
                now_s - 60,
                now_s + 3600,
            ));
            let node = vcfg.storage[0].number();
            let vnet = Network::for_test(vcfg.clone(), "store-0".into())?;
            let mut vol = Volume::open(vdir.path(), &vnet, node, Mount::Initialize)?;
            let v_tgt = (purge_slot % v_shards as usize) as Shard;
            let v_peer = (v_tgt + 1) % v_shards;
            let (rep, ep) = vol.test_purge_pinned_wal(v_tgt, v_peer, tid(101), tid(202))?;
            match rep {
                Reply::Blockers(bs) => ensure!(
                    bs.iter().any(|s| s == "wal_reclamation"),
                    "expected wal_reclamation blocker, got {bs:?}"
                ),
                other => anyhow::bail!("expected Blockers for pinned WAL segment, got {other:?}"),
            }
            ensure!(
                vol.test_cell_requested(v_peer),
                "BUG-04c: Volume::purge did not set requested=true on co-located pinning slot {v_peer}"
            );
            for s in 0..v_shards {
                if s != v_peer {
                    ensure!(
                        !vol.test_cell_requested(s),
                        "non-pinning slot {s} should not have requested=true"
                    );
                }
            }
            let done = vol.test_checkpoint_and_purge(v_peer, tid(101), ep)?;
            ensure!(
                matches!(done, Reply::Done),
                "purge must finish with Reply::Done once pinning peer checkpoints, got {done:?}"
            );
            Ok(())
        },
    );
}

// ============================================================================
// C6 & Bug #6: Watermark Tag & Cluster RangeCache Epoch/Tenant Isolation
// ============================================================================
#[test]
fn prop_c6_bug6_watermark_tag_and_range_cache_epoch_isolation() {
    check(
        "c6_bug6_watermark_range_cache",
        64,
        |r| {
            let p1 = 1 + r.range_u64(0, 100);
            let p2 = 1 + r.range_u64(0, 100);
            let ep1 = r.range_u64(0, 100_000);
            let ep2 = ep1.wrapping_add(1 + r.range_u64(0, 10_000));
            let skew_ms = r.range_u64(100, 30_000);
            let before_a = r.range_i64(1_000_000, 9_000_000);
            let before_b = r.range_i64(1_000_000, 9_000_000);
            (p1, p2, ep1, ep2, skew_ms, before_a, before_b)
        },
        |&(p1, p2, ep1, ep2, skew_ms, ba, bb)| {
            shrink_u64(p1)
                .into_iter()
                .filter(|&v| v > 0)
                .map(|v| (v, p2, ep1, ep2, skew_ms, ba, bb))
                .collect()
        },
        |&(p1, p2, ep1, ep2, skew_ms, before_a, before_b)| -> Result<()> {
            // 1. Tag bit-packing & sentinel 0 rejection:
            let tag1 = wire::watermark_tag(p1, ep1);
            let tag1_ep2 = wire::watermark_tag(p1, ep2);
            ensure!(
                tag1 != 0 && (tag1 & 1) == 1,
                "cacheable tag must have bit 0 set"
            );
            ensure!(
                wire::watermark_policy_matches(tag1, p1),
                "tag must match its policy"
            );
            ensure!(
                !wire::watermark_policy_matches(0, p1),
                "sentinel 0 must NEVER match any policy"
            );
            ensure!(
                wire::watermark_policy_matches(tag1, p2) == (p1 == p2),
                "policy match must be exact"
            );
            if (ep1 & 0x7FFF_FFFF) != (ep2 & 0x7FFF_FFFF) {
                ensure!(
                    tag1 != tag1_ep2,
                    "range_epoch bump must produce distinct tag"
                );
            }

            // 2. Real Client::range_boundary with real Deployment & Health:
            let now_s = super::wall_ms() / 1000;
            let cfg_on = Arc::new(make_test_deployment(
                2,
                true,
                skew_ms,
                now_s - 60,
                now_s + 3600,
            ));
            let cfg_off = Arc::new(make_test_deployment(
                2,
                false,
                skew_ms,
                now_s - 60,
                now_s + 3600,
            ));
            let net_on = Network::for_test(cfg_on.clone(), "select-0".into())?;
            let net_off = Network::for_test(cfg_off.clone(), "select-0".into())?;
            let client_on = Client::new(net_on);
            let client_off = Client::new(net_off);

            let build_loads =
                |tag_slot0: u64, tag_slot1: u64, damaged: bool, skewed: bool| -> Loads {
                    let rev = cfg_on.route().unwrap().revision();
                    cfg_on
                        .storage
                        .iter()
                        .map(|n| {
                            let mut slots = BTreeMap::new();
                            for (s, (tg, bf)) in
                                [(0u32, (tag_slot0, before_a)), (1u32, (tag_slot1, before_b))]
                            {
                                let mut wm = BTreeMap::new();
                                wm.insert(tid(101), (tg, bf));
                                slots.insert(
                                    s,
                                    Load {
                                        damaged: damaged && s == 0,
                                        range_watermarks: wm,
                                        ..Default::default()
                                    },
                                );
                            }
                            (
                                n.number(),
                                Health {
                                    clock_skewed: skewed,
                                    volume: n.volume().unwrap(),
                                    node: n.number(),
                                    revision: rev,
                                    slots,
                                    ..Default::default()
                                },
                            )
                        })
                        .collect()
                };

            let fresh = Instant::now();
            client_off.set_health_for_test(build_loads(tag1, tag1, false, false), fresh);
            ensure!(
                client_off.range_boundary(tid(101), p1, true).is_none(),
                "disabled cache must return None"
            );

            client_on.set_health_for_test(build_loads(tag1, tag1, false, false), fresh);
            ensure!(
                client_on.range_boundary(tid(101), p1, false).is_none(),
                "non-cacheable policy must return None"
            );
            ensure!(
                client_on.range_boundary(tid(202), p1, true).is_none(),
                "missing tenant watermark must return None"
            );
            let (ep_a, safe_a) = client_on
                .range_boundary(tid(101), p1, true)
                .expect("valid cache boundary");
            let exp_before = before_a
                .min(before_b)
                .saturating_sub(skew_ms as i64 + 2_000);
            ensure!(safe_a == exp_before, "safe_before margin mismatch");

            // Sentinel 0, policy mismatch, damaged slot, or clock skew MUST invalidate boundary:
            client_on.set_health_for_test(build_loads(0, tag1, false, false), fresh);
            ensure!(
                client_on.range_boundary(tid(101), p1, true).is_none(),
                "sentinel 0 must disable cache"
            );
            client_on.set_health_for_test(build_loads(tag1, tag1, true, false), fresh);
            ensure!(
                client_on.range_boundary(tid(101), p1, true).is_none(),
                "damaged slot must disable cache"
            );
            client_on.set_health_for_test(build_loads(tag1, tag1, false, true), fresh);
            ensure!(
                client_on.range_boundary(tid(101), p1, true).is_none(),
                "clock skew must disable cache"
            );
            if p1 != p2 {
                client_on.set_health_for_test(build_loads(tag1, tag1, false, false), fresh);
                ensure!(
                    client_on.range_boundary(tid(101), p2, true).is_none(),
                    "policy mismatch must disable cache"
                );
            }

            // Bumping range_epoch on even ONE slot MUST change cache_epoch (invalidating stale cached entries):
            client_on.set_health_for_test(build_loads(tag1_ep2, tag1, false, false), fresh);
            let (ep_b, _) = client_on
                .range_boundary(tid(101), p1, true)
                .expect("valid bumped boundary");
            ensure!(
                ep_a != ep_b,
                "range_epoch change on slot 0 must change cluster RangeCache epoch"
            );
            Ok(())
        },
    );
}

// ============================================================================
// C1 & C3 & Bug #7: Dual-Ring Quorum Intersection + Cutover Clock-Skew Model
// ============================================================================
#[test]
fn prop_c1_c3_bug7_dual_ring_quorum_and_cutover_fence_model() {
    check(
        "c1_c3_bug7_quorum_and_cutover",
        128,
        |r| {
            let mode = [
                WriteMode::Fast,
                WriteMode::Quorum,
                WriteMode::All,
                WriteMode::Async,
            ][r.next_usize(4)];
            let has_spare = mode == WriteMode::All && r.bool();
            let skew_ms = r.range_u64(100, 60_000);
            let t0 = r.range_i64(100_000, 5_000_000);
            let read_skew = r.range_i64(-(skew_ms as i64), skew_ms as i64);
            (mode, has_spare, skew_ms, t0, read_skew)
        },
        |&(mode, has_spare, skew_ms, t0, read_skew)| {
            shrink_u64(skew_ms)
                .into_iter()
                .filter(|&s| s >= 100)
                .map(|s| {
                    (
                        mode,
                        has_spare,
                        s,
                        t0,
                        read_skew.clamp(-(s as i64), s as i64),
                    )
                })
                .collect()
        },
        |&(mode, has_spare, skew_ms, t0, read_skew)| -> Result<()> {
            // C1: Exhaustive quorum intersection across all 2^4 = 16 node subsets (owners {1,2,3} + optional spare 4 replacing 1).
            let spares = if has_spare {
                vec![Spare {
                    node: 4,
                    replaces: vec![1],
                }]
            } else {
                vec![]
            };
            let range = Range {
                start: 0,
                end: 4,
                owners: vec![1, 2, 3],
                spares,
            };
            let w_need = mode.acks();
            let r_need = range.reads(mode);
            let n_nodes = if has_spare { 4u32 } else { 3u32 };
            for w_mask in 0u32..(1 << n_nodes) {
                let w_votes = range.votes(|n| (w_mask & (1 << (n - 1))) != 0);
                if w_votes < w_need {
                    continue;
                }
                for r_mask in 0u32..(1 << 3) {
                    let r_cnt = (0..3u32).filter(|i| (r_mask & (1 << i)) != 0).count();
                    if r_cnt < r_need {
                        continue;
                    }
                    // Primary intersection: if spare 4 took the write replacing 1, owners {2,3} still hold it -> intersects any R=2 subset of {1,2,3}!
                    ensure!(
                        (w_mask & r_mask) != 0,
                        "quorum intersection violated for mode={mode:?} has_spare={has_spare} w={w_mask:#b} r={r_mask:#b}"
                    );
                }
            }

            // Dual-ring confirmed(): old {1,2,3}, next {2,5,6}. Acknowledging ONLY old ring must NOT confirm!
            let dual = Route {
                ring: Ring {
                    version: 1,
                    slots: 4,
                    ranges: vec![range.clone()],
                    active: BTreeSet::from([1, 2, 3, 4]),
                },
                pending: Some(Transition {
                    id: "t".into(),
                    next: Ring {
                        version: 2,
                        slots: 4,
                        ranges: vec![Range {
                            start: 0,
                            end: 4,
                            owners: vec![2, 5, 6],
                            spares: vec![],
                        }],
                        active: BTreeSet::from([2, 5, 6]),
                    },
                }),
            };
            let ok = Outcome {
                inserted: 1,
                ..Default::default()
            };
            let old_only = vec![(1, ok.clone()), (2, ok.clone()), (3, ok.clone())];
            ensure!(
                confirmed(&old_only, &dual, 0, mode.acks()).is_none() || mode == WriteMode::Fast,
                "old-only must not satisfy Quorum/All dual-ring"
            );
            let both = vec![
                (1, ok.clone()),
                (2, ok.clone()),
                (3, ok.clone()),
                (5, ok.clone()),
                (6, ok),
            ];
            ensure!(
                confirmed(&both, &dual, 0, mode.acks()).is_some(),
                "full dual-ring acks must confirm"
            );

            // C3 & Bug #7 (incl. BUG-07b): Rolling cutover clock-skew fence model checker!
            // Both isolated select AND isolated storage require `AUTHORITY_TTL + skew_ms` wait!
            let ttl_ms = AUTHORITY_TTL.as_millis() as i64;
            let select_auth_expiry = t0.saturating_add(ttl_ms);
            for (iso_select, iso_storage) in [(true, false), (false, true), (true, true)] {
                let wait = cutover_fence_wait(skew_ms, iso_select, iso_storage);
                let t_open_writers = t0.saturating_add(wait.as_millis() as i64);
                let select_clock_at_open = t_open_writers.saturating_add(read_skew);
                ensure!(
                    select_clock_at_open >= select_auth_expiry,
                    "Bug #7 STALE WINDOW (iso_select={iso_select}, iso_storage={iso_storage}): wait={}ms insufficient for skew={skew_ms}ms",
                    wait.as_millis()
                );
            }
            // Contrast: zero wait (pre-fix Bug #7) leaves stale read window open!
            ensure!(
                t0 + read_skew.min(0) < select_auth_expiry,
                "counterexample sanity"
            );
            // When NO select or storage is isolated, zero extra wait is needed:
            ensure!(
                cutover_fence_wait(skew_ms, false, false).is_zero(),
                "unisolated cutover should not stall"
            );
            Ok(())
        },
    );
}

// ============================================================================
// C5 & Bug #10: merge::combine Derived Memory/Series Accounting & Raw Parity
// ============================================================================
#[test]
fn prop_c5_bug10_merge_derived_memory_and_raw_parity() {
    check(
        "c5_bug10_merge_derived_and_raw",
        64,
        |r| {
            let n_derived = 1 + r.next_usize(16);
            let derived: Vec<Vec<u8>> = (0..n_derived)
                .map(|i| format!("label_val_{i}_{}", "x".repeat(8 + r.next_usize(40))).into_bytes())
                .collect();
            let pts: Vec<(i64, f64)> = (0..1 + r.next_usize(8))
                .map(|i| (1_000 + i as i64 * 1_000, r.range_i64(-100, 100) as f64))
                .collect();
            let floor = 1_000 + (r.next_usize(pts.len()) as i64) * 1_000;
            (derived, pts, floor)
        },
        |(derived, pts, floor)| {
            shrink_vec(derived, |_| vec![])
                .into_iter()
                .filter(|d| !d.is_empty())
                .map(|d| (d, pts.clone(), *floor))
                .collect()
        },
        |(derived, pts, floor)| -> Result<()> {
            // Bug #10a: LabelNames & LabelValues MUST charge unique `derived` bytes and reject OOM!
            let unique: BTreeSet<&Vec<u8>> = derived.iter().collect();
            let expected_bytes: u64 = unique.iter().map(|d| (d.len() + 4) as u64).sum();
            let split = derived.len() / 2;
            let parts = || {
                vec![
                    ScanResult {
                        derived: derived[..split].to_vec(),
                        ..Default::default()
                    },
                    ScanResult {
                        derived: derived[split..].to_vec(),
                        ..Default::default()
                    },
                ]
            };
            let spec_names = Scan::LabelNames {
                selectors: vec![],
                lo: 0,
                hi: 10_000,
            };
            let ok = merge::combine(
                parts(),
                &spec_names,
                expected_bytes as usize,
                10_000,
                None,
                || Ok(()),
            )?;
            ensure!(
                ok.charge == expected_bytes,
                "Bug #10: derived bytes not accounted in result.charge ({} != {expected_bytes})",
                ok.charge
            );
            let oom = merge::combine(
                parts(),
                &spec_names,
                (expected_bytes - 1) as usize,
                10_000,
                None,
                || Ok(()),
            );
            ensure!(
                oom.is_err() && oom.unwrap_err().is::<SelectionLimit>(),
                "Bug #10: OOM bypass on derived!"
            );

            // Bug #10b: Scan::Labels MUST count unique derived series in `result.matched`!
            let spec_labels = Scan::Labels {
                selectors: vec![],
                lo: 0,
                hi: 10_000,
            };
            let ok_l = merge::combine(
                parts(),
                &spec_labels,
                expected_bytes as usize,
                unique.len(),
                None,
                || Ok(()),
            )?;
            ensure!(
                ok_l.matched == unique.len() as u64,
                "Bug #10: Scan::Labels derived not counted in matched"
            );
            if unique.len() > 1 {
                let too_many = merge::combine(
                    parts(),
                    &spec_labels,
                    expected_bytes as usize,
                    unique.len() - 1,
                    None,
                    || Ok(()),
                );
                ensure!(
                    too_many.is_err() && too_many.unwrap_err().is::<SelectionLimit>(),
                    "Bug #10: series cap bypass on Scan::Labels"
                );
            }

            // C5: Raw merge commutativity / duplicate-replica invariance / floor enforcement:
            let mut key = Vec::new();
            crate::model::encode_key(&mut [(NAME, "prop_metric")], &mut key)?;
            let mk_src = |ord, fl, ps: &[(i64, f64)]| Source {
                key: key.clone(),
                order: Order {
                    received: ord,
                    ..Default::default()
                },
                prefix: None,
                points: ps
                    .iter()
                    .map(|&(ts, v)| Point {
                        ts,
                        bits: v.to_bits(),
                        detail: Box::default(),
                    })
                    .collect(),
                floor: fl,
                count: 0,
                packed: vec![],
            };
            let raw_spec = Scan::Raw {
                matchers: vec![],
                lo: 0,
                hi: 100_000,
            };
            let r_ab = merge::combine(
                vec![
                    ScanResult {
                        sources: vec![mk_src(10, 0, pts)],
                        ..Default::default()
                    },
                    ScanResult {
                        sources: vec![mk_src(20, *floor, pts)],
                        ..Default::default()
                    },
                ],
                &raw_spec,
                1 << 20,
                100,
                None,
                || Ok(()),
            )?;
            let r_ba = merge::combine(
                vec![
                    ScanResult {
                        sources: vec![mk_src(20, *floor, pts)],
                        ..Default::default()
                    },
                    ScanResult {
                        sources: vec![mk_src(10, 0, pts)],
                        ..Default::default()
                    },
                ],
                &raw_spec,
                1 << 20,
                100,
                None,
                || Ok(()),
            )?;
            ensure!(
                r_ab.rows.len() == r_ba.rows.len() && r_ab.rows.len() == 1,
                "raw merge cardinality mismatch"
            );
            ensure!(
                r_ab.rows[0].body == r_ba.rows[0].body && r_ab.rows[0].order == r_ba.rows[0].order,
                "raw merge not commutative"
            );
            Ok(())
        },
    );
}

// ============================================================================
// Bug #14: ClearTenant Invalidates Outstanding Leases Before Removing Directory
// ============================================================================
#[test]
fn prop_bug14_clear_tenant_invalidates_leases_before_unlink() {
    let _io = super::io_test::lock();
    check(
        "bug14_clear_tenant_lease_invalidation",
        16,
        |r| 1 + r.next_usize(4),
        |&n| if n > 1 { vec![1] } else { vec![] },
        |&lease_count| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let now = super::wall_ms();
            let cfg = Arc::new(make_test_deployment(
                1,
                false,
                2000,
                now / 1000 - 60,
                now / 1000 + 3600,
            ));
            let images = Images::new_for_test(dir.path(), cfg.clone())?;
            let mut machine = images.empty(0)?;

            // Write 1 sample to BOTH tenant 101 and tenant 202 so both are live on disk:
            for t in [tid(101), tid(202)] {
                let mut batch = Batch::default();
                let k = batch.key(&mut [(NAME, "m"), ("t", &t.to_string())])?;
                batch.push(k, SampleRef::float(now, 42.0))?;
                let id = Id(1, t.get());
                let chunk = Arc::new(
                    routing::partition(t, 1, &batch, 1, id, 65536)?
                        .pop()
                        .unwrap(),
                );
                let mut grant = make_grant(t, Action::Write, now + 60_000);
                grant.request = id.bytes();
                let w = super::wire::Write {
                    grant,
                    chunk,
                    handoff: None,
                    received: now,
                    epoch: 2,
                    policy: 1,
                };
                machine.apply(Command::Write { write: w, at: now })?;
            }

            // Acquire `lease_count` live leases on tenant 101 + 1 lease on tenant 202:
            let mut leases_101 = Vec::new();
            for i in 0..lease_count {
                let g = make_grant(tid(101), Action::Read, now + 60_000);
                let l = machine
                    .lease(2, 1, now, Id(10, i as u64), g)?
                    .expect("live lease 101");
                ensure!(l.valid(), "fresh lease must be valid");
                leases_101.push(l);
            }
            let lease_202 = machine
                .lease(
                    2,
                    1,
                    now,
                    Id(20, 0),
                    make_grant(tid(202), Action::Read, now + 60_000),
                )?
                .expect("live lease 202");
            ensure!(lease_202.valid(), "lease 202 must be valid");

            // Mark tenant 101 for purge and run ClearTenant:
            let p101 = machine.state.tenants.get_mut(&tid(101)).unwrap();
            p101.record.delete_after = Some(now - 1000);
            p101.record.purge_started_at = Some(now - 1000);
            p101.record.tenant.state = crate::tenant::State::PendingDeletion;
            machine.apply(Command::ClearTenant {
                tenant: tid(101),
                epoch: 1,
                through: 5,
            })?;

            // Bug #14: EVERY lease for 101 MUST now be invalid, while lease 202 remains valid!
            for l in &leases_101 {
                ensure!(
                    !l.valid(),
                    "Bug #14: ClearTenant left live lease valid after removing directory!"
                );
            }
            ensure!(
                lease_202.valid(),
                "unrelated tenant 202 lease must remain valid"
            );
            Ok(())
        },
    );
}

// ============================================================================
// C4 & Bug #9 & Bug #15b: Clock-Skew Lease, Backup Barrier, & Damaged Fallback
// ============================================================================
#[test]
fn prop_c4_bug9_bug15_clock_skew_backup_barrier_and_damaged_fallback() {
    check(
        "c4_bug9_bug15_invariants",
        64,
        |r| {
            let skew_ms = r.range_u64(100, 60_000);
            let ttl_ms = r.range_i64(1_000, 120_000);
            let ready = r.bool();
            let offset_ms = r.range_i64(-5_000, 130_000);
            (skew_ms, ttl_ms, ready, offset_ms)
        },
        |&(skew_ms, ttl_ms, ready, off)| {
            shrink_u64(skew_ms)
                .into_iter()
                .filter(|&s| s >= 100)
                .map(|s| (s, ttl_ms, ready, off))
                .collect()
        },
        |&(skew_ms, ttl_ms, ready, offset_ms)| -> Result<()> {
            // Bug #15b: Deployment::current() respects max_clock_skew_ms (not hardcoded + 2s)!
            let now_s = super::wall_ms().div_euclid(1000);
            let skew_s = skew_ms.div_ceil(1000) as i64;
            let cfg_ok =
                make_test_deployment(2, false, skew_ms, now_s + skew_s, now_s + skew_s + 3600);
            ensure!(
                cfg_ok.current(),
                "Bug #15b: deployment issued within max_clock_skew_ms must be current"
            );
            let cfg_too_far =
                make_test_deployment(2, false, skew_ms, now_s + skew_s + 2, now_s + skew_s + 3602);
            ensure!(
                !cfg_too_far.current(),
                "deployment issued beyond max_clock_skew_ms must be rejected"
            );

            // C4: Backup write-barrier state-machine invariants!
            let wall = super::wall_ms();
            let b = Backup {
                id: Id(1, 2),
                at: wall.saturating_sub(offset_ms),
                expires: wall.saturating_sub(offset_ms).saturating_add(ttl_ms),
                ready,
            };
            if b.frozen() {
                ensure!(
                    b.valid() && !b.ready && !b.expired(),
                    "C4: frozen backup must be valid, not ready, and not expired"
                );
            }
            if !b.valid() {
                ensure!(
                    b.expired() && !b.frozen(),
                    "C4: invalid backup must be expired"
                );
            }
            if b.ready && b.valid() {
                ensure!(
                    !b.frozen() && !b.expired(),
                    "C4: thawed valid backup must be neither frozen nor expired"
                );
            }
            if !b.ready && !b.frozen() {
                ensure!(b.expired(), "C4: unthawed unfrozen backup must be expired");
            }
            Ok(())
        },
    );
}

// ============================================================================
// Cliff #1: Compact OpenVector / ScanVector Bitset & Ticket ID Invariant
// ============================================================================
#[test]
fn prop_cliff1_compact_vector_bitset_and_ticket_ids() {
    check(
        "cliff1_compact_vector_bitset",
        128,
        |r| {
            let exp = r.next_usize(15); // 2^0..=2^14 = 1..=16384
            let shards = 1u32 << exp;
            let n_pick = r.next_usize(64.min(shards as usize) + 1);
            let picked: Vec<Shard> = (0..n_pick)
                .map(|_| r.next_usize(shards as usize) as Shard)
                .collect();
            let vec_id = Id(r.next_u64(), r.next_u64());
            (shards, picked, vec_id)
        },
        |(shards, picked, vec_id)| {
            shrink_vec(picked, |_| vec![])
                .into_iter()
                .map(|p| (*shards, p, *vec_id))
                .collect()
        },
        |(shards, picked, vec_id)| -> Result<()> {
            let blen = wire::slot_bitset_len(*shards);
            ensure!(blen <= 2048, "bitset at <=16384 slots must fit in <= 2 KiB");
            let mut bits = vec![0u8; blen];
            let mut expected = BTreeSet::new();
            for &s in picked {
                wire::bitset_set(&mut bits, s);
                expected.insert(s);
            }
            let got: Vec<Shard> = wire::bitset_iter(&bits, *shards).collect();
            ensure!(
                got.len() == expected.len() && wire::bitset_count(&bits, *shards) == expected.len(),
                "bitset count mismatch"
            );
            ensure!(
                got.iter().copied().eq(expected.iter().copied()),
                "bitset_iter must yield exact sorted slots"
            );
            for &s in &expected {
                ensure!(wire::bitset_has(&bits, s), "bitset_has false for set slot");
            }
            // Ticket ID uniqueness across picked slots:
            let mut ids = BTreeSet::new();
            for &s in &expected {
                ensure!(
                    ids.insert(wire::vector_ticket_id(*vec_id, s)),
                    "vector_ticket_id collision"
                );
            }
            Ok(())
        },
    );
}

// ============================================================================
// End-to-End Volume Bug #3 (Corrupt CUT Manifest Quarantine) & Bug #9 (Recover 403)
// ============================================================================
#[test]
fn prop_bug3_and_bug9_real_volume_quarantine_and_recover_records() {
    let _io = super::io_test::lock();
    check(
        "bug3_bug9_real_volume",
        8,
        |r| {
            let exp = r.next_usize(3); // 1, 2, or 4 shards
            let shards = 1u32 << exp;
            let bad_slot = r.next_usize(shards as usize) as Shard;
            (shards, bad_slot)
        },
        |&(shards, _)| if shards > 1 { vec![(1, 0)] } else { vec![] },
        |&(shards, bad_slot)| -> Result<()> {
            let now_s = super::wall_ms().div_euclid(1000);
            let cfg = Arc::new(make_test_deployment(
                shards,
                false,
                2000,
                now_s - 60,
                now_s + 3600,
            ));
            let node = cfg.storage[0].number();

            // Bug #9: Mount::Recover marks 100% of slots damaged, yet handle().view.records MUST stay populated!
            let rec_dir = tempfile::tempdir()?;
            let net = Network::for_test(cfg.clone(), "store-0".into())?;
            let vol = Volume::open(rec_dir.path(), &net, node, Mount::Recover)?;
            let h = vol.handle().view.health.read().clone();
            ensure!(
                !h.slots.is_empty() && h.slots.values().all(|l| l.damaged),
                "Mount::Recover must quarantine all slots"
            );
            let recs = vol.handle().view.records.read().clone();
            ensure!(
                recs.contains_key(&tid(101)) && recs.contains_key(&tid(202)),
                "Bug #9: all-damaged volume emptied admin auth records!"
            );
            drop(vol);

            // Bug #3: Install a published snapshot CUT pointing at a corrupt manifest file on disk,
            // reopen Volume::open(Mount::Existing), verify `bad_slot` is quarantined, AND `vol.reclaim()` succeeds!
            let cdir = tempfile::tempdir()?;
            let cnet = Network::for_test(cfg.clone(), "store-0".into())?;
            let vol_init = Volume::open(cdir.path(), &cnet, node, Mount::Initialize)?;
            drop(vol_init);
            let bad_hash = wire::sha256(format!("corrupt-cut-{bad_slot}").as_bytes());
            let bad_path = cdir
                .path()
                .join("snapshots")
                .join(super::snapshot::name(&bad_hash));
            fs::write(&bad_path, b"corrupt-manifest-garbage")?;
            let db = Database::open(cdir.path().join("WAL.redb"))?;
            let img = Image {
                shard: bad_slot,
                index: 1,
                hash: bad_hash,
                size: 24,
            };
            let mut tx = db.begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            {
                tx.open_table(CUT)?
                    .insert(bad_slot, pack(&img)?.as_slice())?;
                tx.open_table(END)?.insert(bad_slot, 1u64)?;
            }
            tx.commit()?;
            drop(db);

            let cnet2 = Network::for_test(cfg.clone(), "store-0".into())?;
            let mut reopened = Volume::open(cdir.path(), &cnet2, node, Mount::Existing)?;
            let rh = reopened.handle().view.health.read().clone();
            ensure!(
                rh.slots[&bad_slot].damaged,
                "corrupt CUT manifest must quarantine bad_slot"
            );
            for (&s, load) in &rh.slots {
                if s != bad_slot {
                    ensure!(!load.damaged, "healthy sibling slot {s} must stay online");
                }
            }
            // Pre-fix Bug #3 crashed here inside 250ms maintain() -> reclaim()!
            reopened.reclaim()?;
            ensure!(
                !bad_path.exists(),
                "Bug #3: orphaned corrupt manifest should be swept by reclaim()"
            );
            Ok(())
        },
    );
}

// ============================================================================
// Bug #15a: Async Non-Blocking PurgeCheck State Machine (Off Volume::run())
// ============================================================================
#[test]
fn prop_bug15a_async_purge_nonblocking_state_machine() {
    check(
        "bug15a_async_purge_state_machine",
        32,
        |r| {
            let tenant = [101u64, 202][r.next_usize(2)];
            let epoch = 1 + r.range_u64(0, 100);
            let fail = r.bool();
            let has_blocker = r.bool();
            (tenant, epoch, fail, has_blocker)
        },
        |&(t, ep, fail, blk)| {
            if ep > 1 {
                vec![(t, 1, fail, blk)]
            } else {
                vec![]
            }
        },
        |&(tenant, epoch, fail, has_blocker)| -> Result<()> {
            let mut checks: BTreeMap<(TenantId, u64), PurgeCheck> = BTreeMap::new();
            let key = (tid(tenant), epoch);
            let mut sender_slot = None;

            // 1. First poll spawns async reaper and returns IMMEDIATELY with "remote_reclamation" (never blocks!):
            let mut b1 = BTreeSet::new();
            poll_purge_check(&mut checks, key, &mut b1, |tx| {
                sender_slot = Some(tx);
            })?;
            ensure!(
                b1.contains("remote_reclamation"),
                "first poll must return remote_reclamation while in-flight"
            );
            ensure!(
                matches!(checks.get(&key), Some(PurgeCheck::InFlight(_))),
                "state must be InFlight"
            );

            // 2. Second poll while still pending must NOT respawn and must immediately return "remote_reclamation":
            let mut b2 = BTreeSet::new();
            let mut respawned = false;
            poll_purge_check(&mut checks, key, &mut b2, |_| {
                respawned = true;
            })?;
            ensure!(
                !respawned && b2.contains("remote_reclamation"),
                "pending poll must not respawn or block"
            );

            // 3. Deliver async result:
            let tx = sender_slot.unwrap();
            if fail {
                let _ = tx.send(Err(anyhow::anyhow!("s3 timeout")));
                let mut b3 = BTreeSet::new();
                ensure!(
                    poll_purge_check(&mut checks, key, &mut b3, |_| {}).is_err(),
                    "error must propagate"
                );
                ensure!(
                    !checks.contains_key(&key),
                    "failed check must clear slot for retry"
                );
            } else {
                let expected: BTreeSet<String> = if has_blocker {
                    BTreeSet::from(["remote_objects".into()])
                } else {
                    BTreeSet::new()
                };
                let _ = tx.send(Ok(expected.clone()));
                let mut b3 = BTreeSet::new();
                poll_purge_check(&mut checks, key, &mut b3, |_| {})?;
                ensure!(
                    b3 == expected,
                    "completed poll must surface exact reaper blockers"
                );
                if expected.is_empty() {
                    ensure!(
                        matches!(checks.get(&key), Some(PurgeCheck::Done { .. })),
                        "clean check must cache Done"
                    );
                    let mut b4 = BTreeSet::new();
                    let mut respawned2 = false;
                    poll_purge_check(&mut checks, key, &mut b4, |_| {
                        respawned2 = true;
                    })?;
                    ensure!(
                        !respawned2 && b4.is_empty(),
                        "cached clean Done must serve without respawning"
                    );
                } else {
                    ensure!(
                        !checks.contains_key(&key),
                        "non-empty blocker must clear so next tick retries S3"
                    );
                    let mut b4 = BTreeSet::new();
                    let mut respawned2 = false;
                    poll_purge_check(&mut checks, key, &mut b4, |_| {
                        respawned2 = true;
                    })?;
                    ensure!(
                        respawned2 && b4.contains("remote_reclamation"),
                        "blocker retry must respawn async reaper"
                    );
                }
            }
            Ok(())
        },
    );
}

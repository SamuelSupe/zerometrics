//! Durable storage for standalone tenant directory, audit log, and LSN-watermarked ledger.
use super::super::directory::Audit;
use super::super::quota::{Candidate, Charge, Ledger};
use super::super::{Record, TenantId};
use crate::storage::journal::{atomic_file, le_u32};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, mpsc};
use std::thread;
use tokio::sync::oneshot;

pub(super) const DIRECTORY_FORMAT: u32 = 5;
pub(super) const LEDGER_COMPACT_BYTES: u64 = 2 << 20;
const LEDGER_SNAP_MAGIC: &[u8; 8] = b"ZMLDG002";

fn read_signed(path: &Path, label: &str) -> Result<Vec<u8>> {
    let b = fs::read(path)?;
    let ok = b.len() > 32 && crate::codec::sha256(&b[32..]) == b[..32];
    ensure!(ok, "{label} checksum mismatch");
    Ok(b[32..].to_vec())
}
fn write_signed(dir: &Path, name: &str, data: &[u8]) -> Result<()> {
    let d = crate::codec::sha256(data);
    atomic_file(dir, name, |f| {
        f.write_all(&d)?;
        f.write_all(data)?;
        Ok(())
    })
}

struct FramedLog {
    file: File,
    bytes: u64,
}
impl FramedLog {
    fn open<T: DeserializeOwned>(path: &Path) -> Result<(Self, Vec<T>)> {
        let (mut out, mut pos) = (Vec::new(), 0usize);
        if path.try_exists()? {
            let mut raw = Vec::new();
            File::open(path)?.read_to_end(&mut raw)?;
            while raw.len() - pos >= 8 {
                let (len, crc) = (le_u32(&raw[pos..]) as usize, le_u32(&raw[pos + 4..]));
                let end = pos + 8 + len;
                if end > raw.len() || crc32fast::hash(&raw[pos + 8..end]) != crc {
                    break;
                }
                out.push(crate::codec::decode(&raw[pos + 8..end])?);
                pos = end;
            }
        }
        let valid = pos as u64;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;
        let actual = file.metadata()?.len();
        if actual > valid {
            let removed = actual - valid;
            tracing::warn!(?path, removed_bytes = removed, "truncating torn log tail");
            file.set_len(valid)?;
            file.sync_all()?;
        }
        Ok((Self { file, bytes: valid }, out))
    }
    fn encode_frame<T: Serialize>(v: &T, out: &mut Vec<u8>) -> Result<()> {
        let p = crate::codec::encode(v)?;
        out.extend_from_slice(&u32::try_from(p.len())?.to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&p).to_le_bytes());
        out.extend_from_slice(&p);
        Ok(())
    }
    fn write_bytes(&mut self, buf: &[u8], sync: bool) -> Result<()> {
        let before = self.file.metadata()?.len();
        if let Err(e) = self.file.write_all(buf) {
            let _ = self.file.set_len(before);
            return Err(e.into());
        }
        if sync {
            self.file.sync_data()?;
        }
        self.bytes += buf.len() as u64;
        Ok(())
    }
    fn push<T: Serialize>(&mut self, v: &T, sync: bool) -> Result<()> {
        let mut buf = Vec::new();
        Self::encode_frame(v, &mut buf)?;
        self.write_bytes(&buf, sync)
    }
    fn truncate(&mut self, path: &Path) -> Result<()> {
        File::create(path)?.sync_data()?;
        self.file = OpenOptions::new().create(true).append(true).open(path)?;
        self.bytes = 0;
        Ok(())
    }
}

macro_rules! store_types {
    {
        structs { $($(#[$m:meta])* $vis:vis struct $n:ident { $($fv:vis $f:ident : $t:ty),+ $(,)? })+ }
        enums { $($(#[$em:meta])* $evis:vis enum $en:ident { $($ev:tt)+ })+ }
    } => {
        $($(#[$m])* $vis struct $n { $($fv $f: $t,)+ })+
        $($(#[$em])* $evis enum $en { $($ev)+ })+
    };
}
store_types! {
    structs {
        #[derive(Clone, Serialize, Deserialize)]
        pub(super) struct Directory { pub format: u32, pub cluster: String, pub records: BTreeMap<TenantId, Record> }
        pub(super) struct AuditStore { pub entries: Vec<Audit>, log: FramedLog }
        #[derive(Serialize, Deserialize)]
        struct LedgerSnapshot { lsn: u64, ledgers: BTreeMap<TenantId, Ledger> }
        pub(super) struct LedgerLog { dir: PathBuf, log: FramedLog, lsn: u64 }
        pub(super) struct LedgerWriter { state: WriterState, join: Option<thread::JoinHandle<()>> }
    }
    enums {
        #[derive(Serialize, Deserialize)]
        pub(super) enum LedgerEvent {
            Charge { tenant: TenantId, now: i64, op: Charge }, Elect { tenant: TenantId, now: i64, groups: Vec<Candidate> },
            AdvanceEpoch(TenantId), ResetCollectors(TenantId), Remove(TenantId), Sequenced { lsn: u64, event: Box<LedgerEvent> },
        }
    }
}

impl Directory {
    pub(super) fn read(path: &Path) -> Result<Self> {
        let d: Self = crate::codec::decode(&read_signed(path, "tenant directory")?)?;
        let ok = d.format == DIRECTORY_FORMAT && d.records.iter().all(|(id, r)| *id == r.id());
        ensure!(ok, "tenant directory identity mismatch");
        Ok(d)
    }
    pub(super) fn save(&self, dir: &Path) -> Result<()> {
        write_signed(dir, "TENANTS", &crate::codec::encode(self)?)
    }
}

impl AuditStore {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let (log, entries) = FramedLog::open(&dir.join("AUDIT.log"))?;
        Ok(Self { entries, log })
    }
    pub(super) fn push(&mut self, audit: Audit) -> Result<()> {
        self.log.push(&audit, true)?;
        self.entries.push(audit);
        Ok(())
    }
}

pub(super) type LedgerMap = BTreeMap<TenantId, Arc<Mutex<Ledger>>>;

impl LedgerLog {
    pub(super) fn open(dir: &Path, recs: &BTreeMap<TenantId, Record>) -> Result<(Self, LedgerMap)> {
        let sp = dir.join("LEDGER.snap");
        let (snap_lsn, mut map) = if sp.try_exists()? {
            let data = read_signed(&sp, "ledger snapshot")?;
            if let Some(body) = data.strip_prefix(LEDGER_SNAP_MAGIC) {
                let s: LedgerSnapshot = crate::codec::decode(body)?;
                (s.lsn, s.ledgers)
            } else {
                (0u64, crate::codec::decode(&data)?)
            }
        } else {
            (0u64, BTreeMap::new())
        };
        let (log, events): (FramedLog, Vec<LedgerEvent>) =
            FramedLog::open(&dir.join("LEDGER.log"))?;
        let mut lsn = snap_lsn;
        use LedgerEvent::*;
        for ev in events {
            let (ev, seq) = match ev {
                Sequenced { lsn, .. } if lsn <= snap_lsn => continue,
                Sequenced { lsn, event } => (*event, lsn),
                legacy => (legacy, lsn.saturating_add(1)),
            };
            lsn = lsn.max(seq);
            match ev {
                Charge { tenant, now, op } => {
                    if let Some(r) = recs.get(&tenant) {
                        map.entry(tenant)
                            .or_default()
                            .charge(&r.tenant.quotas, now, op);
                    }
                }
                Elect {
                    tenant,
                    now,
                    groups,
                } => {
                    if let Some(p) = recs.get(&tenant).and_then(|r| r.tenant.ha.as_ref()) {
                        map.entry(tenant).or_default().elect(p, now, &groups);
                    }
                }
                AdvanceEpoch(id) => {
                    if let Some(l) = map.get_mut(&id) {
                        l.advance_epoch();
                    }
                }
                ResetCollectors(id) => {
                    if let Some(l) = map.get_mut(&id) {
                        l.reset_collectors();
                    }
                }
                Remove(id) => {
                    map.remove(&id);
                }
                Sequenced { .. } => {}
            }
        }
        let sharded = map
            .into_iter()
            .map(|(k, v)| (k, Arc::new(Mutex::new(v))))
            .collect();
        Ok((
            Self {
                dir: dir.to_path_buf(),
                log,
                lsn,
            },
            sharded,
        ))
    }
    pub(super) fn write_snapshot(&self, lsn: u64, snap: &BTreeMap<TenantId, Ledger>) -> Result<()> {
        let mut data = LEDGER_SNAP_MAGIC.to_vec();
        let ledgers = snap.clone();
        data.extend_from_slice(&crate::codec::encode(&LedgerSnapshot { lsn, ledgers })?);
        write_signed(&self.dir, "LEDGER.snap", &data)
    }
    pub(super) fn compact(&mut self, lsn: u64, snap: &BTreeMap<TenantId, Ledger>) -> Result<()> {
        self.write_snapshot(lsn, snap)?;
        self.log.truncate(&self.dir.join("LEDGER.log"))
    }
}

type Append = (u64, LedgerEvent, bool, oneshot::Sender<Result<()>>);
type WriterState = Arc<Mutex<(u64, Option<mpsc::Sender<Append>>)>>;

fn run_writer(
    mut log: LedgerLog,
    rx: mpsc::Receiver<Append>,
    ledgers: Arc<RwLock<LedgerMap>>,
    state: WriterState,
) {
    let (mut buf, mut acks) = (Vec::new(), Vec::new());
    let enc = |lsn, ev, b: &mut Vec<u8>| {
        let event = Box::new(ev);
        FramedLog::encode_frame(&LedgerEvent::Sequenced { lsn, event }, b)
    };
    while let Ok((lsn, ev, mut sync, ack)) = rx.recv() {
        buf.clear();
        acks.clear();
        let mut err = enc(lsn, ev, &mut buf).err();
        acks.push(ack);
        for _ in 1..64 {
            let Some((l, e, s, a)) = err.is_none().then(|| rx.try_recv().ok()).flatten() else {
                break;
            };
            sync |= s;
            acks.push(a);
            err = enc(l, e, &mut buf).err();
        }
        let res = err.map_or_else(|| log.log.write_bytes(&buf, sync), Err);
        let msg = res.err().map(|e| e.to_string());
        for tx in acks.drain(..) {
            let _ = tx.send(msg.as_ref().map_or(Ok(()), |m| Err(anyhow::anyhow!("{m}"))));
        }
        if log.log.bytes >= LEDGER_COMPACT_BYTES {
            // Lock order strictly matches callers: ledgers -> per-tenant ledger -> state.
            let (snap, snap_lsn) = {
                let ls = ledgers.read();
                let gs: Vec<_> = ls.iter().map(|(&id, l)| (id, l.lock())).collect();
                let snap_lsn = state.lock().0.saturating_sub(1);
                (
                    gs.iter().map(|(id, g)| (*id, (*g).clone())).collect(),
                    snap_lsn,
                )
            };
            if let Err(e) = log.compact(snap_lsn, &snap) {
                tracing::warn!(error = %e, "ledger compaction failed");
            }
        }
    }
}

impl LedgerWriter {
    pub(super) fn start(log: LedgerLog, ledgers: Arc<RwLock<LedgerMap>>) -> Result<Self> {
        let (tx, rx) = mpsc::channel();
        let state = Arc::new(Mutex::new((log.lsn + 1, Some(tx))));
        let st = state.clone();
        let b = thread::Builder::new().name("zm-ledger".into());
        let join = Some(b.spawn(move || run_writer(log, rx, ledgers, st))?);
        Ok(Self { state, join })
    }
    pub(super) fn enqueue(
        &self,
        ev: LedgerEvent,
        sync: bool,
    ) -> Result<oneshot::Receiver<Result<()>>> {
        let (ack, rx) = oneshot::channel();
        let mut s = self.state.lock();
        let tx = s.1.as_ref().context("ledger writer closed")?;
        tx.send((s.0, ev, sync, ack))
            .map_err(|_| anyhow::anyhow!("ledger writer stopped"))?;
        s.0 += 1;
        Ok(rx)
    }
}
impl Drop for LedgerWriter {
    fn drop(&mut self) {
        self.state.lock().1 = None;
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::{Quotas, Tenant, quota::Usage};

    impl LedgerLog {
        fn append(&mut self, event: LedgerEvent, sync: bool) -> Result<bool> {
            self.lsn += 1;
            let mut buf = Vec::new();
            FramedLog::encode_frame(
                &LedgerEvent::Sequenced {
                    lsn: self.lsn,
                    event: Box::new(event),
                },
                &mut buf,
            )?;
            self.log.write_bytes(&buf, sync)?;
            Ok(self.log.bytes >= LEDGER_COMPACT_BYTES)
        }
    }

    fn test_audit(op: &str, tenant: TenantId) -> Audit {
        Audit {
            at: 1000,
            request: [1; 16],
            actor: "admin".into(),
            grantee: None,
            tenant,
            source: None,
            operation: op.into(),
            reason: "test".into(),
            result: "ok".into(),
        }
    }

    #[test]
    fn audit_and_ledger_logs_truncate_torn_tails_before_subsequent_appends() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let t: TenantId = "101".parse().unwrap();
        let mut records = BTreeMap::new();
        let mut tenant = Tenant {
            ha: None,
            id: t,
            name: "alpha".into(),
            state: crate::tenant::State::Active,
            placement_id: String::new(),
            storage_binding: None,
            storage_binding_version: None,
            retention_hold: false,
            quotas: Quotas {
                samples_per_second: Some(100),
                cold_read_bytes: Some(10_000),
                ..Default::default()
            },
            policy: Default::default(),
        };
        tenant.quotas.query_max_samples = Some(1000);
        records.insert(t, Record::new(tenant, 0));

        {
            AuditStore::open(dir.path())?.push(test_audit("op1", t))?;
        }
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(dir.path().join("AUDIT.log"))?;
            f.write_all(&[99, 0, 0, 0, 0xaa, 0xbb, 0xcc, 0xdd, 1, 2])?;
            f.sync_all()?;
        }
        {
            let mut a = AuditStore::open(dir.path())?;
            assert_eq!(a.entries.len(), 1);
            a.push(test_audit("op2", t))?;
        }
        {
            let a = AuditStore::open(dir.path())?;
            assert_eq!(
                a.entries
                    .iter()
                    .map(|x| x.operation.as_str())
                    .collect::<Vec<_>>(),
                vec!["op1", "op2"]
            );
        }

        let qid = [7u8; 16];
        {
            let (mut log, _) = LedgerLog::open(dir.path(), &records)?;
            log.append(
                LedgerEvent::Charge {
                    tenant: t,
                    now: 1000,
                    op: Charge::Query {
                        id: qid,
                        expires: 10_000,
                    },
                },
                true,
            )?;
            log.append(
                LedgerEvent::Charge {
                    tenant: t,
                    now: 1001,
                    op: Charge::Read {
                        id: qid,
                        lease: [8u8; 16],
                        used: Usage {
                            requests: 2,
                            bytes: 512,
                            decoded: 1024,
                            samples: 50,
                        },
                    },
                },
                true,
            )?;
        }
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(dir.path().join("LEDGER.log"))?;
            f.write_all(&[4, 0, 0, 0, 0x11, 0x22, 0x33, 0x44, 0xde, 0xad, 0xbe, 0xef])?;
            f.sync_all()?;
        }
        {
            let (mut log, map) = LedgerLog::open(dir.path(), &records)?;
            let r = serde_json::to_value(map[&t].lock().report(1002))?;
            assert_eq!(
                (
                    r["chargedColdBytesTotal"].as_u64(),
                    r["chargedRequestsTotal"].as_u64()
                ),
                (Some(512), Some(2))
            );
            log.append(
                LedgerEvent::Charge {
                    tenant: t,
                    now: 1003,
                    op: Charge::Write {
                        id: [9u8; 16],
                        expires: 10_000,
                        samples: 7,
                        decoded: 70,
                        queued: 70,
                    },
                },
                true,
            )?;
        }
        {
            let (_, map) = LedgerLog::open(dir.path(), &records)?;
            let r = serde_json::to_value(map[&t].lock().report(1004))?;
            assert_eq!(
                (
                    r["chargedColdBytesTotal"].as_u64(),
                    r["chargedSamplesTotal"].as_u64()
                ),
                (Some(512), Some(7))
            );
        }
        Ok(())
    }

    #[test]
    fn prop_bug26_crash_idempotent_replay_corrupt_snap_and_legacy() {
        use crate::tenant::Ha;
        use zm_core::prop::{check, shrink_vec};
        #[derive(Clone, Debug)]
        enum Step {
            Write(u8, i64, u64),
            Elect(u8, i64, u8),
            Advance,
            ResetHa,
            Remove,
        }
        let apply_in_mem = |map: &mut BTreeMap<TenantId, Ledger>,
                            t: TenantId,
                            recs: &BTreeMap<TenantId, Record>,
                            s: &Step| {
            let r = &recs[&t];
            match *s {
                Step::Write(id, ts, n) => {
                    map.entry(t).or_default().charge(
                        &r.tenant.quotas,
                        ts,
                        Charge::Write {
                            id: [id; 16],
                            expires: ts + 5000,
                            samples: n,
                            decoded: n * 10,
                            queued: n * 10,
                        },
                    );
                }
                Step::Elect(grp, ts, rep) => {
                    let c = vec![Candidate {
                        group: [grp; 32],
                        replica: [rep; 32],
                        samples: 5,
                    }];
                    map.entry(t)
                        .or_default()
                        .elect(r.tenant.ha.as_ref().unwrap(), ts, &c);
                }
                Step::Advance => {
                    if let Some(l) = map.get_mut(&t) {
                        l.advance_epoch();
                    }
                }
                Step::ResetHa => {
                    if let Some(l) = map.get_mut(&t) {
                        l.reset_collectors();
                    }
                }
                Step::Remove => {
                    map.remove(&t);
                }
            }
        };
        let to_event = |t: TenantId, s: &Step| match *s {
            Step::Write(id, ts, n) => LedgerEvent::Charge {
                tenant: t,
                now: ts,
                op: Charge::Write {
                    id: [id; 16],
                    expires: ts + 5000,
                    samples: n,
                    decoded: n * 10,
                    queued: n * 10,
                },
            },
            Step::Elect(grp, ts, rep) => LedgerEvent::Elect {
                tenant: t,
                now: ts,
                groups: vec![Candidate {
                    group: [grp; 32],
                    replica: [rep; 32],
                    samples: 5,
                }],
            },
            Step::Advance => LedgerEvent::AdvanceEpoch(t),
            Step::ResetHa => LedgerEvent::ResetCollectors(t),
            Step::Remove => LedgerEvent::Remove(t),
        };
        let tid: TenantId = "55".parse().unwrap();
        let mut recs = BTreeMap::new();
        recs.insert(
            tid,
            Record::new(
                Tenant {
                    ha: Some(Ha {
                        failover_timeout: std::time::Duration::from_millis(100),
                        ..Default::default()
                    }),
                    id: tid,
                    name: "t".into(),
                    state: crate::tenant::State::Active,
                    placement_id: String::new(),
                    storage_binding: None,
                    storage_binding_version: None,
                    retention_hold: false,
                    quotas: Quotas {
                        samples_per_second: Some(10_000),
                        queued_bytes: Some(100_000),
                        ..Default::default()
                    },
                    policy: Default::default(),
                },
                0,
            ),
        );
        check(
            "bug26_crash_idempotent_ledger",
            64,
            |r| {
                let len = r.range_u64(3, 14) as usize;
                let mut ts = 1_000i64;
                let mut steps = Vec::with_capacity(len);
                for i in 0..len {
                    ts += r.range_i64(50, 1200);
                    let s = match r.next_usize(6) {
                        0..=2 => Step::Write(i as u8 + 1, ts, r.range_u64(1, 20)),
                        3 => Step::Elect(r.next_usize(2) as u8, ts, r.next_usize(2) as u8),
                        4 => Step::Advance,
                        _ => {
                            if r.bool() {
                                Step::ResetHa
                            } else {
                                Step::Remove
                            }
                        }
                    };
                    steps.push(s);
                }
                let cut = r.range_u64(1, len as u64) as usize;
                (steps, cut)
            },
            |&(ref steps, cut)| {
                shrink_vec(steps, |_| vec![])
                    .into_iter()
                    .filter(|v| !v.is_empty())
                    .map(|v| (v.clone(), cut.min(v.len()).max(1)))
                    .collect()
            },
            |&(ref steps, cut)| -> Result<()> {
                let dir = tempfile::tempdir()?;
                let (mut log, _) = LedgerLog::open(dir.path(), &recs)?;
                let mut expected: BTreeMap<TenantId, Ledger> = BTreeMap::new();
                for s in &steps[..cut] {
                    log.append(to_event(tid, s), false)?;
                    apply_in_mem(&mut expected, tid, &recs, s);
                }
                // Simulate crash right AFTER write_snapshot and BEFORE LEDGER.log truncation!
                log.write_snapshot(log.lsn, &expected)?;
                for s in &steps[cut..] {
                    log.append(to_event(tid, s), false)?;
                    apply_in_mem(&mut expected, tid, &recs, s);
                }
                let (_, recovered) = LedgerLog::open(dir.path(), &recs)?;
                ensure!(
                    recovered.contains_key(&tid) == expected.contains_key(&tid),
                    "tenant presence mismatch"
                );
                if let Some(exp) = expected.get(&tid) {
                    let got = recovered[&tid].lock();
                    let t_check = 500_000;
                    ensure!(
                        serde_json::to_value(got.report(t_check))?
                            == serde_json::to_value(exp.report(t_check))?,
                        "report diverged after un-truncated replay"
                    );
                }
                // Corrupt LEDGER.snap MUST return Err, never silently discard!
                let sp = dir.path().join("LEDGER.snap");
                let mut bytes = fs::read(&sp)?;
                let mid = bytes.len() / 2;
                bytes[mid] ^= 0xff;
                fs::write(&sp, bytes)?;
                ensure!(
                    LedgerLog::open(dir.path(), &recs).is_err(),
                    "corrupt LEDGER.snap was silently ignored"
                );
                Ok(())
            },
        );
        // Legacy unversioned LEDGER.snap + unsequenced LEDGER.log backward-compatibility decode.
        let dir = tempfile::tempdir().unwrap();
        let mut legacy_map = BTreeMap::new();
        legacy_map
            .entry(tid)
            .or_insert_with(Ledger::default)
            .charge(
                &recs[&tid].tenant.quotas,
                1000,
                Charge::Write {
                    id: [1; 16],
                    expires: 5000,
                    samples: 11,
                    decoded: 110,
                    queued: 110,
                },
            );
        write_signed(
            dir.path(),
            "LEDGER.snap",
            &crate::codec::encode(&legacy_map).unwrap(),
        )
        .unwrap();
        let mut buf = Vec::new();
        FramedLog::encode_frame(&to_event(tid, &Step::Write(2, 2000, 9)), &mut buf).unwrap();
        fs::write(dir.path().join("LEDGER.log"), &buf).unwrap();
        let (_, map) = LedgerLog::open(dir.path(), &recs).unwrap();
        let rep = serde_json::to_value(map[&tid].lock().report(2500)).unwrap();
        assert_eq!(rep["chargedSamplesTotal"], 20);
    }
}

//! Durable storage for standalone tenant directory, audit log, and quota/HA ledger.
use super::super::{
    Record, TenantId,
    directory::Audit,
    quota::{Candidate, Charge, Ledger},
};
use crate::storage::journal::le_u32;
use anyhow::{Result, ensure};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub(super) const DIRECTORY_FORMAT: u32 = 5;
pub(super) const LEDGER_COMPACT_BYTES: u64 = 2 << 20;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Directory {
    pub format: u32,
    pub cluster: String,
    pub records: BTreeMap<TenantId, Record>,
}

impl Directory {
    pub(super) fn read(path: &Path) -> Result<Self> {
        let bytes = fs::read(path)?;
        ensure!(
            bytes.len() > 32 && crate::codec::sha256(&bytes[32..]) == bytes[..32],
            "tenant directory checksum mismatch"
        );
        let d: Directory = crate::codec::decode(&bytes[32..])?;
        ensure!(
            d.format == DIRECTORY_FORMAT && d.records.iter().all(|(id, r)| *id == r.id()),
            "tenant directory identity mismatch"
        );
        Ok(d)
    }

    pub(super) fn save(&self, dir: &Path) -> Result<()> {
        let data = crate::codec::encode(self)?;
        let digest = crate::codec::sha256(&data);
        crate::storage::journal::atomic_file(dir, "TENANTS", |f| {
            f.write_all(&digest)?;
            f.write_all(&data)?;
            Ok(())
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum LedgerEvent {
    Charge {
        tenant: TenantId,
        now: i64,
        op: Charge,
    },
    Elect {
        tenant: TenantId,
        now: i64,
        groups: Vec<Candidate>,
    },
    AdvanceEpoch(TenantId),
    ResetCollectors(TenantId),
    Remove(TenantId),
}

fn append_frame<T: Serialize>(file: &mut File, value: &T, sync: bool) -> Result<u64> {
    let payload = crate::codec::encode(value)?;
    let len = u32::try_from(payload.len())?;
    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    let before = file.metadata()?.len();
    if let Err(err) = file.write_all(&frame) {
        let _ = file.set_len(before);
        return Err(err.into());
    }
    if sync {
        file.sync_data()?;
    }
    Ok(frame.len() as u64)
}

fn read_frames<T: serde::de::DeserializeOwned>(path: &Path) -> Result<(Vec<T>, u64)> {
    if !path.try_exists()? {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path)?;
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    let mut out = Vec::new();
    let mut pos = 0usize;
    while raw.len() - pos >= 8 {
        let len = le_u32(&raw[pos..]) as usize;
        let crc = le_u32(&raw[pos + 4..]);
        if len > raw.len() - pos - 8 {
            // Truncated tail after crash: ignore partial trailing frame.
            break;
        }
        let body = &raw[pos + 8..pos + 8 + len];
        if crc32fast::hash(body) != crc {
            break;
        }
        out.push(crate::codec::decode(body)?);
        pos += 8 + len;
    }
    Ok((out, pos as u64))
}

fn open_repaired(path: &Path, valid_len: u64) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let actual_len = file.metadata()?.len();
    if actual_len > valid_len {
        tracing::warn!(
            ?path,
            removed_bytes = actual_len - valid_len,
            "truncating incomplete trailing frame from tenant log"
        );
        file.set_len(valid_len)?;
        file.sync_all()?;
    }
    Ok(file)
}

pub(super) struct AuditStore {
    pub entries: Vec<Audit>,
    file: File,
}

impl AuditStore {
    pub(super) fn open(dir: &Path) -> Result<Self> {
        let path = dir.join("AUDIT.log");
        let (entries, valid_len) = read_frames(&path)?;
        let file = open_repaired(&path, valid_len)?;
        Ok(Self { entries, file })
    }

    pub(super) fn push(&mut self, audit: Audit) -> Result<()> {
        append_frame(&mut self.file, &audit, true)?;
        self.entries.push(audit);
        Ok(())
    }
}

pub(super) type LedgerMap = BTreeMap<TenantId, Arc<Mutex<Ledger>>>;

pub(super) struct LedgerLog {
    dir: PathBuf,
    file: File,
    bytes: u64,
}

impl LedgerLog {
    pub(super) fn open(
        dir: &Path,
        records: &BTreeMap<TenantId, Record>,
    ) -> Result<(Self, LedgerMap)> {
        let snap_path = dir.join("LEDGER.snap");
        let mut map: BTreeMap<TenantId, Ledger> = if snap_path.try_exists()? {
            let bytes = fs::read(&snap_path)?;
            if bytes.len() > 32 && crate::codec::sha256(&bytes[32..]) == bytes[..32] {
                crate::codec::decode(&bytes[32..])?
            } else {
                BTreeMap::new()
            }
        } else {
            BTreeMap::new()
        };
        let log_path = dir.join("LEDGER.log");
        let (events, valid_len): (Vec<LedgerEvent>, u64) = read_frames(&log_path)?;
        for ev in events {
            match ev {
                LedgerEvent::Charge { tenant, now, op } => {
                    if let Some(r) = records.get(&tenant) {
                        map.entry(tenant)
                            .or_default()
                            .charge(&r.tenant.quotas, now, op);
                    }
                }
                LedgerEvent::Elect {
                    tenant,
                    now,
                    groups,
                } => {
                    if let Some(r) = records.get(&tenant)
                        && let Some(policy) = r.tenant.ha.as_ref()
                    {
                        map.entry(tenant).or_default().elect(policy, now, &groups);
                    }
                }
                LedgerEvent::AdvanceEpoch(id) => {
                    if let Some(l) = map.get_mut(&id) {
                        l.advance_epoch();
                    }
                }
                LedgerEvent::ResetCollectors(id) => {
                    if let Some(l) = map.get_mut(&id) {
                        l.reset_collectors();
                    }
                }
                LedgerEvent::Remove(id) => {
                    map.remove(&id);
                }
            }
        }
        let file = open_repaired(&log_path, valid_len)?;
        let sharded = map
            .into_iter()
            .map(|(k, v)| (k, Arc::new(Mutex::new(v))))
            .collect();
        Ok((
            Self {
                dir: dir.to_path_buf(),
                file,
                bytes: valid_len,
            },
            sharded,
        ))
    }

    pub(super) fn needs_compact(&self) -> bool {
        self.bytes >= LEDGER_COMPACT_BYTES
    }

    pub(super) fn append(&mut self, event: &LedgerEvent, sync: bool) -> Result<bool> {
        self.bytes += append_frame(&mut self.file, event, sync)?;
        Ok(self.needs_compact())
    }

    pub(super) fn compact(&mut self, snapshot: &BTreeMap<TenantId, Ledger>) -> Result<()> {
        let data = crate::codec::encode(snapshot)?;
        let digest = crate::codec::sha256(&data);
        crate::storage::journal::atomic_file(&self.dir, "LEDGER.snap", |f| {
            f.write_all(&digest)?;
            f.write_all(&data)?;
            Ok(())
        })?;
        let log_path = self.dir.join("LEDGER.log");
        let fresh = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&log_path)?;
        fresh.sync_data()?;
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        self.bytes = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::{Quotas, Tenant, quota::Usage};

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

        // Write one valid audit entry, then simulate a crash leaving a torn trailing frame.
        {
            let mut audits = AuditStore::open(dir.path())?;
            audits.push(test_audit("op1", t))?;
        }
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(dir.path().join("AUDIT.log"))?;
            f.write_all(&[99, 0, 0, 0, 0xaa, 0xbb, 0xcc, 0xdd, 1, 2])?;
            f.sync_all()?;
        }
        // Reopen must truncate torn tail so `op2` is readable on the next restart.
        {
            let mut audits = AuditStore::open(dir.path())?;
            assert_eq!(audits.entries.len(), 1);
            audits.push(test_audit("op2", t))?;
        }
        {
            let audits = AuditStore::open(dir.path())?;
            let ops: Vec<&str> = audits
                .entries
                .iter()
                .map(|a| a.operation.as_str())
                .collect();
            assert_eq!(ops, vec!["op1", "op2"]);
        }

        // Repeat the same torn-tail recovery test on LEDGER.log + read metering replay.
        let qid = [7u8; 16];
        {
            let (mut log, _) = LedgerLog::open(dir.path(), &records)?;
            log.append(
                &LedgerEvent::Charge {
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
                &LedgerEvent::Charge {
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
            // Corrupt CRC trailing bytes (full header + 4 bytes of wrong CRC).
            f.write_all(&[4, 0, 0, 0, 0x11, 0x22, 0x33, 0x44, 0xde, 0xad, 0xbe, 0xef])?;
            f.sync_all()?;
        }
        {
            let (mut log, map) = LedgerLog::open(dir.path(), &records)?;
            let report = serde_json::to_value(map[&t].lock().report(1002))?;
            assert_eq!(report["chargedColdBytesTotal"], 512);
            assert_eq!(report["chargedRequestsTotal"], 2);
            log.append(
                &LedgerEvent::Charge {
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
            let report = serde_json::to_value(map[&t].lock().report(1004))?;
            assert_eq!(report["chargedColdBytesTotal"], 512);
            assert_eq!(report["chargedSamplesTotal"], 7);
        }
        Ok(())
    }
}

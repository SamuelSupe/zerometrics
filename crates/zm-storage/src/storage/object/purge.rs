//! A purge marker is irreversible and committed before touching an object.
//! Until deletion is confirmed, the manifest is the retry list, including
//! unpublished uploads and superseded object generations.
use super::{Reference, publish};
use crate::{
    storage::{Core, Snapshot, now_ms},
    tenant::Record,
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};

#[derive(Clone)]
pub struct Reaper(Weak<Core>);
impl Snapshot {
    pub fn reaper(&self) -> Reaper {
        Reaper(Arc::downgrade(&self.core))
    }
}
impl Reaper {
    pub async fn check(&self, record: &Record, execute: bool) -> Result<Option<&'static str>> {
        ensure!(record.purging(), "purge not committed");
        let Some(core) = self.0.upgrade() else {
            return Ok(Some("replica_reopening"));
        };
        let Some(b) = &core.config.archive else {
            return Ok(None);
        };
        ensure!(
            b.record == *record && b.scope.tenant == record.id(),
            "wrong purge generation"
        );
        if b.pool.jobs.lock().contains_key(&record.id()) {
            return Ok(Some("archive_workers"));
        }
        let (objects, locations) = {
            let m = core.manifest.lock();
            if !m.book.protections.is_empty() {
                return Ok(Some("protected_backup"));
            }
            let mut refs = publish::objects(&m)
                .into_values()
                .cloned()
                .chain(m.book.retired.values().map(|r| r.object.clone()))
                .chain(m.book.intent.iter().map(|v| v.object.clone()))
                .chain(m.book.raw_intent.iter().map(|v| (*v.part.object).clone()))
                .map(|r| (r.digest, r))
                .collect::<BTreeMap<_, Reference>>();
            let mut locations = m.book.locations.clone();
            for r in refs.values() {
                b.check(r)?;
                locations.insert((r.header.binding.clone(), r.header.binding_version));
                if b.busy(&r.digest) {
                    return Ok(Some("read_leases"));
                }
            }
            (std::mem::take(&mut refs), locations)
        };
        if locations.is_empty() {
            return Ok(None);
        }
        let at = record.purge_started_at.context("purge timestamp missing")?;
        if at.saturating_add(b.pool.limits.gc_grace.as_millis() as i64) > now_ms() {
            return Ok(Some("gc_grace"));
        }
        if execute {
            let _permit = b.pool.archive.acquire().await?;
            for r in objects.values() {
                #[cfg(feature = "fault-injection")]
                crate::storage::crash_at("purge_before_delete");
                b.delete(r)
                    .await
                    .map_err(|_| anyhow::anyhow!("tenant object delete unavailable"))?;
                #[cfg(feature = "fault-injection")]
                crate::storage::crash_at("purge_after_delete");
            }
            for (name, version) in locations {
                if b.history_remaining(&name, version)
                    .await
                    .map_err(|_| anyhow::anyhow!("provider history unverified"))?
                {
                    return Ok(Some("object_versions"));
                }
            }
        }
        Ok(None)
    }
}

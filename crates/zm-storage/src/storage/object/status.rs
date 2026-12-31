use super::{hex, publish};
use crate::storage::Snapshot;
use serde_json::{Value, json};
use std::sync::atomic::Ordering::Relaxed;
impl Snapshot {
    pub fn storage_usage(&self) -> anyhow::Result<Value> {
        let cfg = self.config();
        let disk = crate::storage::space::local_bytes(&cfg.data_dir)?;
        let data = &self.state;
        let bytes = data.segments.iter().map(|p| p.part.size).sum::<u64>();
        let points = data.segments.iter().map(|p| p.part.count).sum::<u64>();
        let m = self.core.manifest.lock();
        let mut out = json!({
            "shard":cfg.identity.as_ref().map(|s|s.shard),
            "registeredSeries":data.series,"rawBlockBytes":bytes,"rawBlockSamples":points,
            "headSamples":data.limit,"localBytes":disk,"remoteBytes":publish::remote_bytes(&m),
            "pendingUploadBytes":m.book.intent.as_ref().map_or(0,|i|i.object.size)+m.book.raw_intent.as_ref().map_or(0,|i|i.part.object.size),
            "retiredBytes":m.book.retired.values().map(|v|v.object.size).sum::<u64>(),
        });
        drop(m);
        if let Some(b) = &cfg.archive {
            let s = &b.stats;
            let (borrowed, evicted) = b.pool.cache.metrics(b.scope.tenant);
            out["objects"] = json!({"requests":s.requests.load(Relaxed),"joinedReads":s.joined.load(Relaxed),"downloads":s.downloads.load(Relaxed),
                "uploads":s.uploads.load(Relaxed),"cacheHits":s.hits.load(Relaxed),
                "nodeCacheBorrowedBytes":borrowed,"nodeCacheEvictions":evicted,
                "maintenanceRequests":s.maintenance_requests.load(Relaxed),
                "maintenanceDownloadBytes":s.maintenance_downloads.load(Relaxed),
                "nodeCacheBytes":b.pool.cache.usage(b.scope.tenant),"failures":s.failures.load(Relaxed)});
        }
        Ok(out)
    }
    pub fn archive_status(&self) -> Value {
        let Some(b) = &self.config().archive else {
            return json!({"enabled":false});
        };
        let m = self.core.manifest.lock();
        let tiers=m.tiers.iter().filter(|(_,t)|t.policy.storage.remote()).map(|(name,t)|{
            let latest=t.windows.keys().take_while(|end|t.remote.contains_key(end)).last();
            let pending=t.windows.keys().find(|end|!t.remote.contains_key(end));
            let local=t.windows.values().flatten().map(|p|p.size).sum::<u64>();
            let evicted=t.remote.keys().filter(|end|t.windows[end].is_empty()).count();
            json!({"name":name,"localBytes":local,"windows":t.windows.len(),"published":t.remote.len(),
                "firstPendingEndMs":pending,"publishedThroughMs":latest,"remoteOnly":evicted})
        }).collect::<Vec<_>>();
        let counters = &b.stats;
        let objects = publish::objects(&m);
        let refs=objects.values().map(|r|json!({"digest":hex(&r.digest),"bytes":r.size,"tier":r.header.tier,
            "policy":r.header.policy,"generation":r.header.generation,"bindingVersion":r.header.binding_version,
            "first":r.header.first,"last":r.header.last})).collect::<Vec<_>>();
        json!({"enabled":true,"shard":b.scope.shard,"generation":m.book.generation,"tiers":tiers,"objects":refs,
            "sealedBeforeMs":m.book.sealed_before,"remoteBytes":publish::remote_bytes(&m),
            "archiveDelayMs":b.flow.delay().as_millis() as u64,
            "repairRequired":counters.suspect.lock().keys().map(|h|hex(h)).collect::<Vec<_>>(),
            "repaired":counters.repairs.load(Relaxed),
            "maintenanceRequests":counters.maintenance_requests.load(Relaxed),
            "maintenanceDownloadBytes":counters.maintenance_downloads.load(Relaxed),
            "retired":m.book.retired.len(),"pinned":m.book.protections.len(),"pendingUpload":m.book.intent.is_some() || m.book.raw_intent.is_some(),
            "raw":{"remoteOnly":m.book.raw.len(),"remoteBytes":m.book.raw.values().map(|v|v.object.size).sum::<u64>(),"localBytes":m.parts.iter().filter(|p|!m.book.raw.contains_key(&p.file)).map(|p|p.size).sum::<u64>()},
            "cacheBytes":b.pool.cache.usage(b.scope.tenant),"cacheHits":counters.hits.load(Relaxed),
            "approvedRequests":counters.approved_requests.load(Relaxed),"approvedBytes":counters.approved_bytes.load(Relaxed),
            "requests":counters.requests.load(Relaxed),"joinedReads":counters.joined.load(Relaxed),"inFlightReads":b.downloads.active(),"downloadedBytes":counters.downloads.load(Relaxed),
            "uploadedBytes":counters.uploads.load(Relaxed),"verified":counters.verified.load(Relaxed),
            "failures":counters.failures.load(Relaxed),"lastError":*counters.last_error.lock(),
            "capabilities":counters.probe.lock().clone()})
    }
}

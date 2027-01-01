//! Two-tier LRU object cache and budgeted, single-flight, pipelined cold reads.
use super::ColdFailure::{self, Quota, Unavailable};
use super::{
    Binding, Hash, Reference,
    backend::st,
    format::{self, Block, Index},
    hex, parse_hex32,
};
use crate::codec::{self as wire, Id, Orders, sha256};
use crate::model::Point;
use crate::storage::{Snapshot, now_ms};
use crate::tenant::{NodeResources, Quotas, TenantId, quota::Usage};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
    stream::{FuturesUnordered, StreamExt},
};
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicBool, AtomicU8,
    Ordering::{Acquire, Relaxed},
};
use std::sync::{Arc, OnceLock, Weak};
use std::{io::Read, ops::Range, time::Duration};

type Meter = Box<dyn Fn(Usage) -> Result<()> + Send + Sync>;
type Download = Shared<BoxFuture<'static, Result<Bytes, ColdFailure>>>;
type Flight = Mutex<Option<Download>>;

fn is_quota(e: &anyhow::Error) -> bool {
    matches!(e.downcast_ref::<ColdFailure>(), Some(Quota))
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
struct Key(TenantId, Hash);
impl Key {
    fn new(r: &Reference, s: u64, e: u64) -> Result<Self> {
        Ok(Self(
            r.header.identity.tenant,
            sha256(&wire::encode(&(r, s, e))?),
        ))
    }
    fn path(&self, root: &Path) -> PathBuf {
        root.join(self.0.to_string()).join(hex(&self.1))
    }
}
struct Entry(u64, u64, u64, Option<Arc<Index>>); // clock, version, bytes, index
#[derive(Default)]
struct Account {
    used: [u64; 2],
    share: u64,
    age: [BTreeMap<u64, Key>; 2],
    evictions: u64,
}
#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    clock: u64,
    version: u64,
    used: [u64; 2],
    tenants: HashMap<TenantId, Account>,
}
impl State {
    fn touch(&mut self, id: Key) -> Option<&Entry> {
        let e = self.entries.get_mut(&id)?;
        let age = &mut self.tenants.get_mut(&id.0)?.age[e.3.is_none() as usize];
        age.remove(&e.0);
        self.clock += 1;
        e.0 = self.clock;
        age.insert(e.0, id);
        Some(e)
    }
    fn remove(&mut self, id: Key, unlink: Option<&Path>) {
        let Some(e) = self.entries.remove(&id) else {
            return;
        };
        let t = e.3.is_none() as usize;
        self.used[t] = self.used[t].saturating_sub(e.2);
        if let Some(a) = self.tenants.get_mut(&id.0) {
            a.age[t].remove(&e.0);
            a.used[t] = a.used[t].saturating_sub(e.2);
        }
        if let Some(r) = unlink.filter(|_| e.3.is_none()) {
            let _ = fs::remove_file(id.path(r));
        }
    }
    fn insert(&mut self, c: &Cache, id: Key, bytes: u64, idx: Option<Arc<Index>>, quota: u64) {
        self.remove(id, None);
        let t = idx.is_none() as usize;
        (self.clock, self.version) = (self.clock + 1, self.version + 1);
        self.entries
            .insert(id, Entry(self.clock, self.version, bytes, idx));
        self.used[t] += bytes;
        let a = self.tenants.entry(id.0).or_default();
        (a.share, a.used[t]) = (quota, a.used[t] + bytes);
        a.age[t].insert(self.clock, id);
        while self.used[t] > c.capacity[t] {
            let vic = self.tenants.values().filter_map(|a| {
                a.age[t]
                    .first_key_value()
                    .map(|(&clk, &k)| ((a.share > 0, a.used[t] <= a.share, clk), k))
            });
            let Some((_, key)) = vic.min_by_key(|(r, _)| *r) else {
                break;
            };
            if let Some(a) = self.tenants.get_mut(&key.0) {
                a.evictions += 1;
            }
            self.remove(key, Some(&c.root));
        }
    }
}
pub(super) struct Cache {
    capacity: [u64; 2],
    minimum_free_mib: usize,
    space: crate::storage::space::Space,
    root: PathBuf,
    state: Mutex<State>,
}
impl Cache {
    pub fn new(cfg: &NodeResources, dir: &Path, cluster: &str) -> Self {
        let base = cfg.disk_cache_dir.as_deref().unwrap_or(dir);
        let c = Self {
            root: base.join("object-cache-v3").join(cluster),
            minimum_free_mib: cfg.minimum_free_mib,
            space: Default::default(),
            capacity: [
                (cfg.index_cache_mib as u64) << 20,
                (cfg.disk_cache_gib as u64) << 30,
            ],
            state: Default::default(),
        };
        c.recover();
        c
    }
    fn recover(&self) {
        let Ok(list) = fs::read_dir(&self.root) else {
            return;
        };
        let mut s = self.state.lock();
        for sub in list.flatten() {
            let Ok(id) = sub.file_name().to_string_lossy().parse::<TenantId>() else {
                continue;
            };
            if !sub.file_type().is_ok_and(|f| f.is_dir()) {
                continue;
            }
            let Ok(es) = fs::read_dir(sub.path()) else {
                continue;
            };
            for e in es
                .flatten()
                .filter(|e| e.file_type().is_ok_and(|f| f.is_file()))
            {
                let n = e.file_name();
                let Some(name) = n.to_str() else { continue };
                if name.starts_with(".pending-") {
                    let _ = fs::remove_file(e.path());
                } else if let (Some(h), Ok(m)) = (parse_hex32(name), e.metadata()) {
                    s.insert(self, Key(id, h), m.len(), None, 0);
                }
            }
        }
    }
    fn index(&self, k: Key) -> Option<Arc<Index>> {
        self.state.lock().touch(k)?.3.clone()
    }
    fn insert_index(&self, k: Key, n: u64, v: Arc<Index>, q: u64, en: &AtomicBool) {
        if n <= self.capacity[0]
            && let mut s = self.state.lock()
            && en.load(Acquire)
        {
            s.insert(self, k, n, Some(v), q);
        }
    }
    fn compressed(&self, k: Key, size: u64, hash: Hash) -> Option<Bytes> {
        let (ver, exp) = {
            let mut s = self.state.lock();
            let e = s.touch(k).filter(|e| e.3.is_none())?;
            (e.1, e.2)
        };
        if exp == size
            && let Ok(mut f) = File::open(k.path(&self.root))
            && f.metadata().is_ok_and(|m| m.len() == size)
        {
            let mut data = Vec::with_capacity(size as usize);
            let ok = f.read_to_end(&mut data).is_ok()
                && data.len() as u64 == size
                && sha256(&data) == hash;
            if ok {
                return Some(data.into());
            }
        }
        let mut s = self.state.lock();
        let stale = s
            .entries
            .get(&k)
            .is_some_and(|e| e.1 == ver && e.3.is_none());
        if stale {
            s.remove(k, Some(&self.root));
        }
        None
    }
    fn insert_block(&self, k: Key, data: &[u8], quota: u64, enabled: &AtomicBool) {
        let n = data.len() as u64;
        if n > self.capacity[1] || !enabled.load(Acquire) {
            return;
        }
        let path = k.path(&self.root);
        let dir = path.parent().unwrap();
        let ok = fs::create_dir_all(dir).is_ok()
            && self.space.check(dir, self.minimum_free_mib, n).is_ok();
        if !ok {
            return;
        }
        let stage = dir.join(format!(".pending-{}", hex(&Id::new().bytes())));
        if fs::write(&stage, data).is_ok() {
            let mut s = self.state.lock();
            if enabled.load(Acquire) && fs::rename(&stage, &path).is_ok() {
                return s.insert(self, k, n, None, quota);
            }
        }
        let _ = fs::remove_file(stage);
    }
    pub fn clear(&self, id: TenantId) -> Result<()> {
        let mut s = self.state.lock();
        let keys: Vec<_> = s.entries.keys().filter(|k| k.0 == id).copied().collect();
        keys.into_iter().for_each(|k| s.remove(k, Some(&self.root)));
        s.tenants.remove(&id);
        let dir = self.root.join(id.to_string());
        if dir.try_exists()? {
            fs::remove_dir_all(dir)?;
        }
        Ok(())
    }
    pub fn set_share(&self, id: TenantId, share: u64) {
        if let Some(a) = self.state.lock().tenants.get_mut(&id) {
            a.share = share;
        }
    }
    pub fn usage(&self, id: TenantId) -> u64 {
        self.state
            .lock()
            .tenants
            .get(&id)
            .map_or(0, |a| a.used[0] + a.used[1])
    }
    pub fn metrics(&self, id: TenantId) -> (u64, u64) {
        let g = self.state.lock();
        g.tenants.get(&id).map_or((0, 0), |a| {
            (
                a.used[0].saturating_sub(a.share) + a.used[1].saturating_sub(a.share),
                a.evictions,
            )
        })
    }
}

#[derive(Default)]
pub struct Budget {
    usage: Mutex<Usage>,
    pub(super) ahead: Option<Box<Mutex<super::raw::ReadAhead>>>,
    _local: Option<Arc<tokio::sync::OwnedRwLockReadGuard<()>>>,
    pub meter: OnceLock<Meter>,
    failure: AtomicU8,
    failed: tokio::sync::Notify,
    pub orders: OnceLock<Arc<RwLock<Orders>>>,
}
impl Budget {
    pub(in crate::storage) fn maintenance() -> Self {
        Self {
            ahead: Some(Box::default()),
            ..Self::default()
        }
    }
    pub fn local(g: Arc<tokio::sync::OwnedRwLockReadGuard<()>>) -> Self {
        Self {
            _local: Some(g),
            ..Self::default()
        }
    }
    fn fail(&self, code: u8) {
        self.failure.store(code, Relaxed);
        self.failed.notify_waiters();
    }
    fn report(&self, used: Usage) -> Result<()> {
        let Some(Err(e)) = self.meter.get().map(|f| f(used)) else {
            return Ok(());
        };
        self.fail(if is_quota(&e) { 2 } else { 1 });
        self.result()
    }
    pub fn result(&self) -> Result<()> {
        match self.failure.load(Relaxed) {
            0 => Ok(()),
            1 => Err(Unavailable.into()),
            _ => Err(Quota.into()),
        }
    }
    pub fn samples(&self, q: &Quotas, count: u64) -> Result<()> {
        let Some(lim) = q.query_max_samples.filter(|_| self.orders.get().is_none()) else {
            return Ok(());
        };
        let mut u = self.usage.lock();
        u.samples = u.samples.saturating_add(count);
        if count > 0 {
            self.report(*u)?;
        }
        if u.samples > lim {
            self.fail(2);
            return Err(Quota.into());
        }
        Ok(())
    }
    fn charge(&self, b: &Binding, dl: u64, dec: u64, mem: u64) -> Result<()> {
        let (q, mut u) = (b.quotas(), self.usage.lock());
        let bytes = u.bytes.saturating_add(dl);
        let (reqs, tot) = (
            u.requests + u64::from(dl > 0),
            u.decoded.saturating_add(dec),
        );
        ensure!(tot <= mem && dl <= mem, Quota);
        if self.meter.get().is_none() {
            let ok = q.cold_read_bytes.is_none_or(|n| bytes <= n)
                && q.cold_read_requests.is_none_or(|n| reqs <= n);
            ensure!(ok, Quota);
            if dl > 0
                && let Some(rate) = q.cold_read_mib_per_second
            {
                let (mut lim, now) = (b.cold_rate.lock(), now_ms() / 1000);
                if now > lim.0 {
                    *lim = (now, 0);
                }
                let amt = lim.1.saturating_add(dl);
                ensure!(amt <= rate.saturating_mul(1 << 20), Quota);
                lim.1 = amt;
            }
        }
        (u.bytes, u.requests, u.decoded) = (bytes, reqs, tot);
        if dl == 0 && q.query_memory_mib.is_none() {
            self.result()
        } else {
            self.report(*u)
        }
    }
}

#[derive(Default)]
pub(super) struct Downloads(Mutex<HashMap<Key, Weak<Flight>>>);
impl Downloads {
    pub(super) fn active(&self) -> usize {
        self.0
            .lock()
            .values()
            .filter(|v| v.strong_count() != 0)
            .count()
    }
    fn join(&self, key: Key) -> Arc<Flight> {
        let mut f = self.0.lock();
        if let Some(s) = f.get(&key).and_then(Weak::upgrade) {
            return s;
        }
        if f.len() > 1024 {
            f.retain(|_, v| v.strong_count() > 0);
        }
        let s = Arc::new(Mutex::new(None));
        f.insert(key, Arc::downgrade(&s));
        s
    }
}

struct Reading<'a, F>(
    &'a Arc<Binding>,
    &'a Reference,
    &'a Budget,
    &'a mut F,
    u64,
    u64,
);
impl<'a, F: FnMut() -> Result<()>> Reading<'a, F> {
    fn key(&self, s: u64, e: u64) -> Result<Key> {
        Key::new(self.1, s, e)
    }
    fn valid(&mut self) -> Result<()> {
        (self.3)()?;
        ensure!(self.0.enabled.load(Acquire), "archive read revoked");
        self.2.result()
    }
    fn start_range(&mut self, rg: Range<u64>) -> Result<(Arc<Flight>, Download)> {
        let (b, bytes) = (self.0, rg.end - rg.start);
        self.valid()?;
        ensure!(bytes <= self.5, Quota);
        let fl = b.downloads.join(self.key(rg.start, rg.end)?);
        let read = {
            self.valid()?;
            let mut slot = fl.lock();
            if let Some(p) = slot.as_ref() {
                b.stats.inc(st::JOINED, 1);
                p.clone()
            } else {
                self.2.charge(b, bytes, 0, self.5)?;
                if self.2.meter.get().is_some() {
                    b.stats.inc(st::APP_REQ, 1);
                    b.stats.inc(st::APP_BYTES, bytes);
                }
                self.valid()?;
                let (bd, rf) = (b.clone(), self.1.clone());
                let p = async move {
                    let _g = (bd.flow.cold.acquire().await?, bd.pool.cold.acquire().await?);
                    bd.read_range(&rf, rg, false).await
                }
                .map(|r| r.map_err(|_| Unavailable))
                .boxed()
                .shared();
                *slot = Some(p.clone());
                p
            }
        };
        Ok((fl, read))
    }
    fn await_one<T>(&mut self, fut: impl Future<Output = T>) -> Result<T> {
        let b = self.0;
        b.wait(async {
            tokio::pin!(fut);
            loop {
                let (rev, fail) = (b.revoked.notified(), self.2.failed.notified());
                self.valid()?;
                tokio::select! {
                    biased;
                    res = &mut fut => return Ok(res),
                    _ = rev => self.valid()?,
                    _ = fail => self.valid()?,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => self.valid()?,
                }
            }
        })
    }
    fn index(&mut self) -> Result<Arc<Index>> {
        self.valid()?;
        let (b, r) = (self.0, self.1);
        b.check(r)?;
        let k = self.key(r.offset, r.size)?;
        if let Some(v) = b.pool.cache.index(k) {
            b.stats.inc(st::HITS, 1);
            return Ok(v);
        }
        let (_f, read) = self.start_range(r.offset..r.size)?;
        let bytes = self.await_one(read)??;
        ensure!(sha256(&bytes) == r.index, "object index checksum mismatch");
        let hd = bytes.get(..4).context("short archive index")?;
        self.2
            .charge(b, 0, u32::from_le_bytes(hd.try_into()?) as u64, self.5)?;
        let idx = Arc::new(format::index(r, &bytes)?);
        self.valid()?;
        b.pool
            .cache
            .insert_index(k, idx.cache_bytes(), idx.clone(), self.4, &b.enabled);
        Ok(idx)
    }
    fn blocks(
        &mut self,
        bs: &[&Block],
        mut f: impl FnMut(&Block, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let (b, cache) = (self.0, &self.0.pool.cache);
        let cap = (b.pool.limits.archive_range_kib as u64) << 10;
        let (mut misses, mut pos) = (Vec::new(), 0);
        while pos < bs.len() {
            self.valid()?;
            let blk = bs[pos];
            let k = self.key(blk.offset, blk.offset + blk.size)?;
            if let Some(d) = cache.compressed(k, blk.size, blk.hash) {
                b.stats.inc(st::HITS, 1);
                self.2.charge(b, 0, blk.decoded, self.5)?;
                f(blk, &d)?;
                pos += 1;
                continue;
            }
            let (mut end, mut next) = (blk.offset + blk.size, pos + 1);
            while let Some(a) = bs.get(next)
                && a.offset == end
                && a.offset + a.size - blk.offset <= cap
            {
                (end, next) = (end + a.size, next + 1);
            }
            misses.push((pos..next, blk.offset..end));
            pos = next;
        }
        let width = b.quotas().cold_parallelism(&b.pool.limits).max(1);
        let mut pend = misses.into_iter().peekable();
        let (mut inf, mut buf) = (FuturesUnordered::new(), 0u64);
        loop {
            while inf.len() < width
                && let Some((_, rg)) = pend.peek()
                && (inf.is_empty() || buf.saturating_add(rg.end - rg.start) <= self.5)
            {
                let (sl, rg) = pend.next().unwrap();
                let (sz, (fl, dl)) = (rg.end - rg.start, self.start_range(rg.clone())?);
                buf += sz;
                inf.push(async move {
                    let _k = fl;
                    (sl, rg.start, sz, dl.await)
                });
            }
            let Some((sl, start, sz, data)) = self.await_one(inf.next())? else {
                break;
            };
            buf -= sz;
            let data = data?;
            for &p in &bs[sl] {
                self.valid()?;
                let pk = &data[(p.offset - start) as usize..][..p.size as usize];
                self.2.charge(b, 0, p.decoded, self.5)?;
                f(p, pk)?;
                self.valid()?;
                let k = self.key(p.offset, p.offset + p.size)?;
                cache.insert_block(k, pk, self.4, &b.enabled);
            }
        }
        self.valid()
    }
    fn finish(mut self, res: Result<()>) -> Result<()> {
        let Err(e) = res else { return Ok(()) };
        if e.downcast_ref::<crate::storage::SelectionLimit>().is_some() {
            return Err(e);
        }
        if is_quota(&e) {
            self.2.failure.store(2, Relaxed);
            return Err(Quota.into());
        }
        if self.valid().is_ok() {
            self.0.flag(self.1);
            self.0.stats.inc(st::FAIL, 1);
        }
        self.2.failure.fetch_max(1, Relaxed);
        Err(Unavailable.into())
    }
}
impl Snapshot {
    pub(in crate::storage) fn archive_columns(
        &self,
        r: &Reference,
        end: i64,
        base: &str,
        ids: &[u32],
        chk: &mut impl FnMut() -> Result<()>,
        mut emit: impl FnMut(u32, &[u8], Vec<Point>) -> Result<()>,
    ) -> Result<()> {
        let b = self.config().archive.as_ref().ok_or(Unavailable)?;
        let q = b.quotas().cache_bytes.unwrap_or(u64::MAX);
        let mem = (self.config().query_memory_mib as u64) << 20;
        let mut read = Reading(b, r, &self.cold, chk, q, mem);
        let res = (|| {
            let idx = read.index()?;
            let (sel, mut plain): (Vec<_>, _) = (idx.select(base, end, ids).collect(), Vec::new());
            read.blocks(&sel, |blk, data| {
                for col in format::decode_into::<&[u8]>(blk, data, &mut plain)? {
                    if ids.binary_search(&col.id).is_err() {
                        continue;
                    }
                    let ok = (col.id as usize) < self.state.series
                        && self.core.catalog.read().key_equals(col.id, col.key);
                    ensure!(ok, "wrong archive dictionary");
                    if let Some(o) = self.cold.orders.get() {
                        let ok = o.read().get(col.id as usize) == Some(col.order);
                        ensure!(ok, "wrong archive source order");
                    }
                    emit(col.id, col.key, format::decode_col(col.data)?)?;
                }
                Ok(())
            })
        })();
        read.finish(res)
    }
}
impl super::raw::Source {
    pub(super) fn query_page(
        &self,
        h: Hash,
        off: u64,
        dec: u64,
        bud: &Budget,
        out: &mut [u8],
    ) -> Result<()> {
        let mut ok = || bud.result();
        let q = self.binding.quotas().cache_bytes.unwrap_or(u64::MAX);
        let (b, r) = (&self.binding, &self.part.object);
        let mut read = Reading(b, r, bud, &mut ok, q, self.memory);
        let (size, ids) = (out.len() as u64, format::Postings::List(vec![]));
        let blk = Block {
            offset: off,
            size,
            decoded: dec,
            hash: h,
            end: 0,
            ids,
        };
        let res = read.blocks(&[&blk], |_, bytes| {
            ensure!(sha256(bytes) == h, "raw block digest mismatch");
            out.copy_from_slice(bytes);
            Ok(())
        });
        read.finish(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Tier;
    use crate::model::{Batch, MetricKind, NAME, SampleRef};
    use crate::storage::object::backend::UploadBody;
    use crate::storage::replica::{NoopWindows, Replica, Shared};
    use crate::tenant::{Location, NodeResources, Policy, TierStorage};
    use std::collections::BTreeMap;
    use zm_core::prop;

    #[test]
    fn idle_ssd_can_be_borrowed_and_is_reclaimed_before_a_neighbors_older_block() {
        let dir = tempfile::tempdir().unwrap();
        let mut cache = Cache::new(
            &NodeResources {
                minimum_free_mib: 0,
                ..Default::default()
            },
            dir.path(),
            "node",
        );
        cache.capacity[1] = 12;
        let a = "101".parse().unwrap();
        let b = "202".parse().unwrap();
        let enabled = AtomicBool::new(true);
        let block = b"test";
        let key = |tenant, id| Key(tenant, [id; 32]);
        cache.insert_block(key(b, 0), block, 8, &enabled);
        cache.insert_block(key(a, 1), block, 4, &enabled);
        cache.insert_block(key(a, 2), block, 4, &enabled);
        assert_eq!(cache.metrics(a), (4, 0));
        cache.insert_block(key(b, 3), block, 8, &enabled);
        assert_eq!(cache.metrics(a), (0, 1));
        assert_eq!(cache.usage(b), 8);
        assert!(cache.compressed(key(a, 1), 4, sha256(block)).is_none());
        assert!(cache.compressed(key(b, 0), 4, sha256(block)).is_some());
    }

    #[test]
    fn prop_bug24_tier_isolation_and_recovered_tenant_eviction() {
        let a: TenantId = "101".parse().unwrap();
        let b: TenantId = "202".parse().unwrap();
        let stale: TenantId = "303".parse().unwrap();
        let enabled = AtomicBool::new(true);
        let dummy_idx = Arc::new(Index {
            header: super::super::Header {
                format: 3,
                identity: crate::tenant::Identity {
                    cluster: "c".into(),
                    tenant: a,
                    shard: 0,
                    dictionary: 1,
                },
                tier: "t1".into(),
                policy: 1,
                binding: "cold".into(),
                binding_version: 1,
                generation: 1,
                upload: [0; 16],
                step: 60_000,
                first: 60_000,
                last: 60_000,
                contributions: false,
            },
            blocks: vec![],
            metrics: BTreeMap::new(),
        });
        prop::check(
            "bug24_tier_isolation_and_recovery_share",
            48,
            |r| (8 + r.next_usize(32), 1 + r.next_usize(4)),
            |&(sz, extra)| {
                prop::shrink_u64(sz as u64)
                    .into_iter()
                    .filter(|&x| x >= 8)
                    .map(move |x| (x as usize, extra))
                    .collect()
            },
            |&(sz, extra)| {
                let dir = tempfile::tempdir().unwrap();
                let stale_hash = [0xAA; 32];
                let stale_dir = dir
                    .path()
                    .join("object-cache-v3")
                    .join("node")
                    .join(stale.to_string());
                fs::create_dir_all(&stale_dir).unwrap();
                let stale_data = vec![0x5Au8; sz];
                fs::write(stale_dir.join(hex(&stale_hash)), &stale_data).unwrap();
                let mut cache = Cache::new(
                    &NodeResources {
                        minimum_free_mib: 0,
                        ..Default::default()
                    },
                    dir.path(),
                    "node",
                );
                // SSD capacity fits exactly 2 blocks; RAM capacity fits tenant A's full share.
                let share = sz as u64;
                cache.capacity = [share * 4, share * 2];
                let block = vec![0x11u8; sz];
                let h = sha256(&block);
                let ka = Key(a, [1; 32]);
                let kb1 = Key(b, [2; 32]);
                let kb2 = Key(b, [3; 32]);
                // 1) Insert active tenant A, then touch recovered `stale` so `stale` has a NEWER LRU clock than A.
                //    Inserting active tenant B must STILL evict recovered `stale` (share=0) before older active A!
                cache.insert_block(ka, &block, share, &enabled);
                if cache
                    .compressed(Key(stale, stale_hash), sz as u64, sha256(&stale_data))
                    .is_none()
                {
                    return Err("recovered stale block was not readable before eviction".into());
                }
                cache.insert_block(kb1, &block, share, &enabled);
                if cache
                    .compressed(Key(stale, stale_hash), sz as u64, sha256(&stale_data))
                    .is_some()
                {
                    return Err("recovered stale tenant survived ahead of active tenants".into());
                }
                if cache.compressed(ka, sz as u64, h).is_none()
                    || cache.compressed(kb1, sz as u64, h).is_none()
                {
                    return Err("active tenant evicted instead of recovered stale tenant".into());
                }
                // 2) Fill tenant A's RAM index cache up to its full share (tier 0) -> must NOT affect SSD (tier 1)!
                for i in 0..extra {
                    cache.insert_index(
                        Key(a, [0x80 + i as u8; 32]),
                        share / extra as u64,
                        dummy_idx.clone(),
                        share,
                        &enabled,
                    );
                }
                if cache.metrics(a).0 != 0 {
                    return Err(format!(
                        "RAM index usage leaked into borrowed metrics: {:?}",
                        cache.metrics(a)
                    ));
                }
                // Tenant B inserts a 2nd block -> B is now over its SSD share (`2*sz > share`), so B must be evicted, NOT A!
                cache.insert_block(kb2, &block, share, &enabled);
                if cache.compressed(ka, sz as u64, h).is_none() {
                    return Err(
                        "tenant A SSD block evicted because of RAM index usage (tier bleed)".into(),
                    );
                }
                let s = cache.state.lock();
                if s.used[0] > cache.capacity[0] || s.used[1] > cache.capacity[1] {
                    return Err(format!(
                        "capacity exceeded: used={:?} cap={:?}",
                        s.used, cache.capacity
                    ));
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_bug24_concurrent_insert_block_never_self_evicts() {
        prop::check(
            "bug24_concurrent_insert_block_race",
            16,
            |r| {
                let len = 32 + r.next_usize(256);
                let data: Vec<u8> = (0..len).map(|_| r.next_u32() as u8).collect();
                let iters = 16 + r.next_usize(32);
                (data, iters)
            },
            |(data, iters)| {
                prop::shrink_u64(*iters as u64)
                    .into_iter()
                    .filter(|&n| n >= 4)
                    .map(|n| (data.clone(), n as usize))
                    .collect()
            },
            |(data, iters)| -> Result<(), String> {
                let dir = tempfile::tempdir().unwrap();
                let cache = Cache::new(
                    &NodeResources {
                        minimum_free_mib: 0,
                        ..Default::default()
                    },
                    dir.path(),
                    "node",
                );
                let enabled = AtomicBool::new(true);
                let k = Key("101".parse().unwrap(), [0x42; 32]);
                let hash = sha256(data);
                cache.insert_block(k, data, 1 << 20, &enabled);
                let v0 = cache.state.lock().entries[&k].1;
                // Touching must preserve version; overwriting must bump version.
                assert!(cache.compressed(k, data.len() as u64, hash).is_some());
                assert_eq!(cache.state.lock().entries[&k].1, v0);
                cache.insert_block(k, data, 1 << 20, &enabled);
                assert!(cache.state.lock().entries[&k].1 > v0);
                // Concurrent overwrites + reads on same key must never observe ENOENT or self-evict.
                let missed = std::sync::atomic::AtomicBool::new(false);
                std::thread::scope(|sc| {
                    for _ in 0..2 {
                        sc.spawn(|| {
                            for _ in 0..*iters {
                                cache.insert_block(k, data, 1 << 20, &enabled);
                            }
                        });
                        sc.spawn(|| {
                            for _ in 0..*iters {
                                if cache.compressed(k, data.len() as u64, hash).as_deref()
                                    != Some(data.as_slice())
                                {
                                    missed.store(true, std::sync::atomic::Ordering::Relaxed);
                                }
                            }
                        });
                    }
                });
                if missed.load(std::sync::atomic::Ordering::Relaxed) {
                    return Err("concurrent insert_block caused read miss / self-eviction".into());
                }
                if cache.compressed(k, data.len() as u64, hash).as_deref() != Some(data.as_slice())
                {
                    return Err("final block missing after concurrent overwrites".into());
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_c9_concurrent_non_adjacent_range_pipelining_and_merging() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let dir = tempfile::tempdir().unwrap();
        let step = 60_000i64;
        let policy = Policy {
            backfill_window: Duration::from_secs(60),
            tiers: vec![Tier {
                name: "t1".into(),
                interval: Duration::from_secs(60),
                retention: Duration::from_secs(86400),
                rules: vec![],
                storage: TierStorage {
                    location: Location::Object,
                    evict_after: Duration::from_secs(120),
                },
            }],
            ..Default::default()
        };
        let res_unmerged = NodeResources {
            minimum_free_mib: 0,
            archive_range_kib: 0,
            cold_read_concurrency: 4,
            ..Default::default()
        };
        let (pool0, _rec0, cfg0) = super::super::testutil::fs_fixture(
            dir.path(),
            "101",
            policy.clone(),
            Quotas::default(),
            res_unmerged,
        );
        let shared0 = Shared::new(1, pool0.clone(), Arc::new(NoopWindows));
        let mut rep = Replica::open(cfg0.clone(), &shared0, &cfg0.data_dir, true).unwrap();
        let mut batch = Batch::default();
        let mut expected_all = BTreeMap::<u32, (Vec<u8>, Vec<Point>)>::new();
        for i in 0..8u32 {
            let mut key = Vec::new();
            crate::model::encode_key(&mut [(NAME, "m"), ("s", &format!("s{i}"))], &mut key)
                .unwrap();
            let k = batch.canonical_key(&key).unwrap();
            batch
                .push(k, SampleRef::float(10_000 + i64::from(i), i as f64 * 2.5))
                .unwrap();
        }
        rep.commit(batch, 20_000).unwrap();
        let snap = rep.snapshot(20_000);
        let b0 = cfg0.archive.as_ref().unwrap();
        // Build ZMO3 with target=1 so each of the 8 series lands in its own distinct block!
        let hdr = super::super::Header::for_binding(b0, 3, "t1", 1, step, (step, step), true);
        let mut bld = format::Builder::new(hdr, 1).unwrap();
        let (mut enc, mut words) = (Vec::new(), Vec::new());
        for id in 0..8u32 {
            let key = snap.core.catalog.read().key(id).to_vec();
            let pt = Point {
                ts: 0,
                bits: (id as f64 * 3.25).to_bits(),
                detail: Box::new([]),
            };
            enc.clear();
            crate::storage::codec::encode(&[pt.as_ref()], &mut enc, &mut words).unwrap();
            bld.add(
                step,
                format::Column {
                    id,
                    key: key.as_slice(),
                    kind: MetricKind::Gauge,
                    order: crate::codec::Order {
                        ordinal: id,
                        ..Default::default()
                    },
                    data: enc.as_slice(),
                },
            )
            .unwrap();
            expected_all.insert(id, (key, vec![pt]));
        }
        let (obj_ref, obj_bytes) = bld.finish().unwrap();
        b0.wait(b0.upload_obj(&obj_ref, UploadBody::Buf(obj_bytes.into())))
            .unwrap();

        // Second pool pointing at SAME FS object store with archive_range_kib=4096 for adjacent merging check.
        let mut plat_merged = cfg0.platform.clone();
        plat_merged.node_resources.archive_range_kib = 4096;
        let pool_m = super::super::Pool::new(&plat_merged, "test", &dir.path().join("pool-m"));
        let mut cfg_m = cfg0.clone();
        cfg_m.platform = plat_merged;
        pool_m.attach(&mut cfg_m, &_rec0).unwrap();
        let shared_m = Shared::new(1, pool_m.clone(), Arc::new(NoopWindows));
        let rep_m = Replica::open(cfg_m.clone(), &shared_m, &cfg0.data_dir, true).unwrap();
        let b_m = cfg_m.archive.as_ref().unwrap();

        prop::check(
            "c9_concurrent_non_adjacent_range_pipelining",
            24,
            |r| {
                let mut mask = (r.next_u32() & 0xFF) as u8;
                if mask == 0 {
                    mask = 0b1010_0101;
                }
                mask
            },
            |&mask| {
                let mut out = Vec::new();
                for bit in 0..8 {
                    let sub = mask & !(1 << bit);
                    if sub != 0 && sub != mask {
                        out.push(sub);
                    }
                }
                out
            },
            |&mask| {
                let ids: Vec<u32> = (0..8u32).filter(|i| (mask & (1 << i)) != 0).collect();
                let want: BTreeMap<_, _> = ids
                    .iter()
                    .map(|id| (*id, expected_all[id].clone()))
                    .collect();
                let has_adjacent = ids.windows(2).any(|w| w[0] + 1 == w[1]);

                // 1) Unmerged pipelined read (archive_range_kib = 0)
                pool0.clear(_rec0.id()).unwrap();
                let before0 = b0.stats.get(st::REQS);
                let mut got0 = BTreeMap::new();
                let snap0 = rep.snapshot(20_000);
                let mut check = || Ok(());
                snap0
                    .archive_columns(&obj_ref, step, "m", &ids, &mut check, |id, k, pts| {
                        got0.insert(id, (k.to_vec(), pts));
                        Ok(())
                    })
                    .map_err(|e| format!("unmerged archive_columns failed: {e}"))?;
                let reqs0 = b0.stats.get(st::REQS) - before0;
                if got0 != want {
                    return Err("unmerged concurrent range read returned wrong rows".into());
                }

                // 2) Merged pipelined read (archive_range_kib = 4096)
                pool_m.clear(_rec0.id()).unwrap();
                let before_m = b_m.stats.get(st::REQS);
                let mut got_m = BTreeMap::new();
                let snap_m = rep_m.snapshot(20_000);
                snap_m
                    .archive_columns(&obj_ref, step, "m", &ids, &mut check, |id, k, pts| {
                        got_m.insert(id, (k.to_vec(), pts));
                        Ok(())
                    })
                    .map_err(|e| format!("merged archive_columns failed: {e}"))?;
                let reqs_m = b_m.stats.get(st::REQS) - before_m;
                if got_m != want {
                    return Err("merged concurrent range read returned wrong rows".into());
                }
                if has_adjacent && reqs_m >= reqs0 {
                    return Err(format!(
                        "adjacent merging did not reduce requests: merged={reqs_m} unmerged={reqs0} ids={ids:?}"
                    ));
                }
                Ok(())
            },
        );

        // 3) Verify cold_read_requests quota enforcement + tamper rejection on non-adjacent ranges.
        let mut q_rec = _rec0.clone();
        q_rec.tenant.quotas.cold_read_requests = Some(1);
        let pool_q = super::super::Pool::new(&cfg0.platform, "test", &dir.path().join("pool-q"));
        let mut cfg_q = cfg0.clone();
        pool_q.attach(&mut cfg_q, &q_rec).unwrap();
        let shared_q = Shared::new(1, pool_q, Arc::new(NoopWindows));
        let rep_q = Replica::open(cfg_q, &shared_q, &cfg0.data_dir, true).unwrap();
        let mut check = || Ok(());
        let err = rep_q
            .snapshot(20_000)
            .archive_columns(
                &obj_ref,
                step,
                "m",
                &[0, 3, 6],
                &mut check,
                |_, _, _| Ok(()),
            )
            .unwrap_err();
        assert!(is_quota(&err), "expected Quota error, got {err}");

        // 4) Tamper a block byte on the FS store and verify archive_columns rejects & flags suspect.
        let obj_path = dir
            .path()
            .join("objects")
            .join("test")
            .join("tenants")
            .join(_rec0.id().to_string())
            .join(obj_ref.key());
        let mut disk_bytes = std::fs::read(&obj_path).unwrap();
        let tamper_at = (obj_ref.offset as usize) - 1;
        disk_bytes[tamper_at] ^= 0xFF;
        std::fs::write(&obj_path, &disk_bytes).unwrap();
        pool0.clear(_rec0.id()).unwrap();
        let err = rep
            .snapshot(20_000)
            .archive_columns(&obj_ref, step, "m", &[7], &mut check, |_, _, _| Ok(()))
            .unwrap_err();
        assert!(
            matches!(err.downcast_ref::<ColdFailure>(), Some(Unavailable)),
            "expected Unavailable, got {err}"
        );
        assert!(
            b0.stats.suspect.lock().contains_key(&obj_ref.digest),
            "tampered object was not flagged suspect"
        );
    }
}

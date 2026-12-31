use super::{
    Binding, ColdFailure, Reference,
    cache::Key,
    format::{self, Block, Index},
};
use crate::{
    codec::Orders,
    model::Point,
    storage::{Snapshot, codec, now_ms},
    tenant::Quotas,
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::HashMap,
    ops::Range,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{
            AtomicU8,
            Ordering::{Acquire, Relaxed},
        },
    },
    time::Duration,
};

use crate::tenant::quota::Usage;
type Meter = Box<dyn Fn(Usage) -> Result<()> + Send + Sync>;
#[derive(Default)]
pub struct Budget {
    usage: Mutex<Usage>,
    pub(super) ahead: Option<Box<Mutex<super::raw::ReadAhead>>>,
    // Detached blocking selectors can outlive a disconnected HTTP client.
    // Keep the standalone tenant barrier until the last snapshot is dropped.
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
    pub fn local(guard: Arc<tokio::sync::OwnedRwLockReadGuard<()>>) -> Self {
        Self {
            _local: Some(guard),
            ..Self::default()
        }
    }
    fn report(&self, used: Usage) -> Result<()> {
        if let Some(charge) = self.meter.get()
            && let Err(e) = charge(used)
        {
            if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) {
                self.failure.store(2, Relaxed);
            } else {
                self.failure.store(1, Relaxed);
            }
            self.failed.notify_waiters();
            self.result()?;
        }
        Ok(())
    }
    pub fn result(&self) -> Result<()> {
        match self.failure.load(Relaxed) {
            0 => Ok(()),
            1 => Err(ColdFailure::Unavailable.into()),
            _ => Err(ColdFailure::Quota.into()),
        }
    }
    pub fn samples(&self, q: &Quotas, count: u64) -> Result<()> {
        if self.orders.get().is_none()
            && let Some(limit) = q.query_max_samples
        {
            let mut used = self.usage.lock();
            used.samples = used.samples.saturating_add(count);
            if count > 0 {
                self.report(*used)?;
            }
            if used.samples > limit {
                self.failure.store(2, Relaxed);
                self.failed.notify_waiters();
                return Err(ColdFailure::Quota.into());
            }
        }
        Ok(())
    }
    fn charge(&self, b: &Binding, download: u64, decoded: u64, memory: u64) -> Result<()> {
        let q = &b.record.tenant.quotas;
        let mut used = self.usage.lock();
        let bytes = used.bytes.saturating_add(download);
        let requests = used.requests + u64::from(download > 0);
        let total = used.decoded.saturating_add(decoded);
        ensure!(total <= memory && download <= memory, ColdFailure::Quota);
        if self.meter.get().is_none() {
            ensure!(
                q.cold_read_bytes.is_none_or(|n| bytes <= n)
                    && q.cold_read_requests.is_none_or(|n| requests <= n),
                ColdFailure::Quota
            );
        }
        if self.meter.get().is_none()
            && download > 0
            && let Some(rate) = q.cold_read_mib_per_second
        {
            let mut limit = b.cold_rate.lock();
            let now = now_ms() / 1000;
            if now > limit.0 {
                *limit = (now, 0);
            }
            let amount = limit.1.saturating_add(download);
            ensure!(amount <= rate.saturating_mul(1 << 20), ColdFailure::Quota);
            limit.1 = amount;
        }
        used.bytes = bytes;
        used.requests = requests;
        used.decoded = total;
        // Decoding a cached block consumes local scan memory but no IO.
        // Only a tenant-wide memory cap needs a directory commit for that
        // increment. A later download still reports the cumulative ticket.
        if download == 0 && q.query_memory_mib.is_none() {
            return self.result();
        }
        self.report(*used)
    }
}

type Download = Shared<BoxFuture<'static, Result<Bytes, ColdFailure>>>;
type Flight = Mutex<Option<Download>>;

/// Scoped to one binding and authorization epoch. The map cannot keep the
/// provider task alive after the last authorized waiter has gone away.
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
        let mut flights = self.0.lock();
        if let Some(f) = flights.get(&key).and_then(Weak::upgrade) {
            return f;
        }
        if flights.len() > 1024 {
            flights.retain(|_, f| f.strong_count() > 0);
        }
        let slot = Arc::new(Mutex::new(None));
        flights.insert(key, Arc::downgrade(&slot));
        slot
    }
}

struct Reading<'a, F> {
    binding: &'a Arc<Binding>,
    r: &'a Reference,
    budget: &'a Budget,
    check: &'a mut F,
    quota: u64,
    memory: u64,
}
impl<F: FnMut() -> Result<()>> Reading<'_, F> {
    fn valid(&mut self) -> Result<()> {
        (self.check)()?;
        ensure!(self.binding.enabled.load(Acquire), "archive read revoked");
        self.budget.result()
    }
    fn range(&mut self, range: Range<u64>) -> Result<Bytes> {
        let b = self.binding;
        self.valid()?;
        let bytes = range.end - range.start;
        ensure!(bytes <= self.memory, ColdFailure::Quota);
        let flight = b.downloads.join(Key::new(self.r, range.start, range.end)?);
        let read = {
            self.valid()?;
            let mut slot = flight.lock();
            if let Some(pending) = slot.as_ref() {
                b.stats.joined.fetch_add(1, Relaxed);
                pending.clone()
            } else {
                // Only one request pays for physical I/O. Each reader still
                // verifies the result and consumes its own decoding budget.
                self.budget.charge(b, bytes, 0, self.memory)?;
                if self.budget.meter.get().is_some() {
                    b.stats.approved_requests.fetch_add(1, Relaxed);
                    b.stats.approved_bytes.fetch_add(bytes, Relaxed);
                }
                self.valid()?;
                let binding = b.clone();
                let reference = self.r.clone();
                let pending = async move {
                    let _tenant = binding.flow.cold.acquire().await?;
                    let _permit = binding.pool.cold.acquire().await?;
                    binding.range(&reference, range).await
                }
                .map(|result| result.map_err(|_| ColdFailure::Unavailable))
                .boxed()
                .shared();
                *slot = Some(pending.clone());
                pending
            }
        };
        b.wait(async {
            tokio::pin!(read);
            loop {
                let revoked = b.revoked.notified();
                let failed = self.budget.failed.notified();
                self.valid()?;
                tokio::select! {
                    biased;
                    result = &mut read => return Ok(result?),
                    _ = revoked => self.valid()?,
                    _ = failed => self.valid()?,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => self.valid()?,
                }
            }
        })
    }
    fn index(&mut self) -> Result<Arc<Index>> {
        self.valid()?;
        let r = self.r;
        let b = self.binding;
        b.check(r)?;
        let cache = &b.pool.cache;
        let k = Key::new(r, r.offset, r.size)?;
        if let Some(v) = cache.index(k) {
            b.stats.hits.fetch_add(1, Relaxed);
            return Ok(v);
        }
        let bytes = self.range(r.offset..r.size)?;
        ensure!(
            crate::codec::sha256(&bytes) == r.index,
            "object index checksum mismatch"
        );
        let size =
            u32::from_le_bytes(bytes.get(..4).context("short archive index")?.try_into()?) as u64;
        self.budget.charge(b, 0, size, self.memory)?;
        let idx = Arc::new(format::index(r, &bytes)?);
        self.valid()?;
        cache.insert_index(k, idx.cache_bytes(), idx.clone(), self.quota, &b.enabled);
        Ok(idx)
    }
    fn blocks(
        &mut self,
        blocks: &[&Block],
        mut emit: impl FnMut(&Block, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let b = self.binding;
        let cache = &b.pool.cache;
        let mut pos = 0;
        while pos < blocks.len() {
            self.valid()?;
            let block = blocks[pos];
            let k = Key::new(self.r, block.offset, block.offset + block.size)?;
            if let Some(data) = cache.compressed(k, block.size, block.hash) {
                b.stats.hits.fetch_add(1, Relaxed);
                self.budget.charge(b, 0, block.decoded, self.memory)?;
                emit(block, &data)?;
                pos += 1;
                continue;
            }
            let mut end = block.offset + block.size;
            let mut next = pos + 1;
            while let Some(adj) = blocks.get(next)
                && adj.offset == end
                && adj.offset + adj.size - block.offset
                    <= (b.pool.limits.archive_range_kib as u64) << 10
            {
                end += adj.size;
                next += 1;
            }
            let data = self.range(block.offset..end)?;
            for &part in &blocks[pos..next] {
                self.valid()?;
                let offset = (part.offset - block.offset) as usize;
                let packed = &data[offset..offset + part.size as usize];
                self.budget.charge(b, 0, part.decoded, self.memory)?;
                emit(part, packed)?;
                self.valid()?;
                cache.insert_block(
                    Key::new(self.r, part.offset, part.offset + part.size)?,
                    packed,
                    self.quota,
                    &b.enabled,
                );
            }
            pos = next;
        }
        self.valid()
    }
}
impl Snapshot {
    pub(in crate::storage) fn archive_columns(
        &self,
        r: &Reference,
        end: i64,
        base: &str,
        ids: &[u32],
        check: &mut impl FnMut() -> Result<()>,
        mut emit: impl FnMut(u32, &[u8], Vec<Point>) -> Result<()>,
    ) -> Result<()> {
        let b = self
            .config()
            .archive
            .as_ref()
            .ok_or(ColdFailure::Unavailable)?;
        let mut read = Reading {
            binding: b,
            r,
            budget: &self.cold,
            check,
            quota: b.record.tenant.quotas.cache_bytes.unwrap_or(u64::MAX),
            memory: (self.config().query_memory_mib as u64) << 20,
        };
        let result = (|| {
            let index = read.index()?;
            let selected: Vec<_> = index.select(base, end, ids).collect();
            let mut plain = Vec::new();
            read.blocks(&selected, |block, data| {
                for col in format::decode_into::<&[u8]>(block, data, &mut plain)? {
                    if ids.binary_search(&col.id).is_err() {
                        continue;
                    }
                    ensure!(
                        (col.id as usize) < self.state.series
                            && self.core.catalog.read().key_equals(col.id, col.key),
                        "wrong archive dictionary"
                    );
                    if let Some(orders) = self.cold.orders.get() {
                        ensure!(
                            orders.read().get(col.id as usize) == Some(col.order),
                            "wrong archive source order"
                        );
                    }
                    let mut row = Vec::new();
                    codec::decode(col.data, i64::MIN, i64::MAX, &mut row)?;
                    emit(col.id, col.key, row)?;
                }
                Ok(())
            })
        })();
        if let Err(e) = result {
            if e.downcast_ref::<crate::storage::SelectionLimit>().is_some() {
                return Err(e);
            }
            if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) {
                self.cold.failure.store(2, Relaxed);
                return Err(ColdFailure::Quota.into());
            }
            if read.valid().is_ok() {
                b.flag(r);
                b.stats.failures.fetch_add(1, Relaxed);
            }
            self.cold.failure.fetch_max(1, Relaxed);
            return Err(ColdFailure::Unavailable.into());
        }
        Ok(())
    }
}

impl super::raw::Source {
    pub(super) fn query_page(
        &self,
        hash: super::Hash,
        offset: u64,
        decoded: u64,
        budget: &Budget,
        out: &mut [u8],
    ) -> Result<()> {
        let b = &self.binding;
        let r = &self.part.object;
        let mut valid = || budget.result();
        let mut read = Reading {
            binding: b,
            r,
            budget,
            check: &mut valid,
            quota: b.record.tenant.quotas.cache_bytes.unwrap_or(u64::MAX),
            memory: self.memory,
        };
        let block = Block {
            offset,
            size: out.len() as u64,
            decoded,
            hash,
            end: 0,
            ids: format::Postings::List(vec![]),
        };
        match read.blocks(&[&block], |_, bytes| {
            ensure!(
                crate::codec::sha256(bytes) == hash,
                "raw block digest mismatch"
            );
            out.copy_from_slice(bytes);
            Ok(())
        }) {
            Ok(()) => Ok(()),
            Err(e) if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) => {
                budget.failure.store(2, Relaxed);
                Err(ColdFailure::Quota.into())
            }
            Err(_) => {
                if read.valid().is_ok() {
                    b.flag(r);
                    b.stats.failures.fetch_add(1, Relaxed);
                }
                budget.failure.fetch_max(1, Relaxed);
                Err(ColdFailure::Unavailable.into())
            }
        }
    }
}

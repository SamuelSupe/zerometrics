use super::{Hash, Reference, format::Index, hex};
use crate::{
    codec::{self as wire, Id, sha256},
    tenant::{NodeResources, TenantId},
};
use anyhow::Result;
use bytes::Bytes;
use parking_lot::Mutex;
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Acquire},
    },
};

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub(super) struct Key(TenantId, Hash);
impl Key {
    pub fn new(r: &Reference, start: u64, end: u64) -> Result<Self> {
        Ok(Self(
            r.header.identity.tenant,
            sha256(&wire::encode(&(r, start, end))?),
        ))
    }
    fn path(&self, root: &Path) -> PathBuf {
        root.join(self.0.to_string()).join(hex(&self.1))
    }
}
struct Entry {
    clock: u64,
    bytes: u64,
    index: Option<Arc<Index>>,
}
#[derive(Default)]
struct Account {
    bytes: u64,
    share: u64,
    age: [BTreeMap<u64, Key>; 2],
    evictions: u64,
}
#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    clock: u64,
    // 0 = in-memory indexes, 1 = compressed SSD blocks.
    used: [u64; 2],
    tenants: HashMap<TenantId, Account>,
}
impl State {
    fn touch(&mut self, id: Key) -> Option<&Entry> {
        let entry = self.entries.get_mut(&id)?;
        let account = self.tenants.get_mut(&id.0)?;
        let age = &mut account.age[entry.index.is_none() as usize];
        age.remove(&entry.clock);
        self.clock += 1;
        entry.clock = self.clock;
        age.insert(entry.clock, id);
        Some(entry)
    }
    fn evict(&mut self, id: Key, root: &Path) {
        if let Some(e) = self.entries.remove(&id) {
            let tier = e.index.is_none() as usize;
            self.used[tier] = self.used[tier].saturating_sub(e.bytes);
            if let Some(account) = self.tenants.get_mut(&id.0) {
                account.age[tier].remove(&e.clock);
                account.bytes = account.bytes.saturating_sub(e.bytes);
            }
            if e.index.is_none() {
                let _ = fs::remove_file(id.path(root));
            }
        }
    }
    fn insert(
        &mut self,
        cache: &Cache,
        id: Key,
        bytes: u64,
        index: Option<Arc<Index>>,
        quota: u64,
    ) {
        let tier = index.is_none() as usize;
        self.clock += 1;
        self.entries.insert(
            id,
            Entry {
                clock: self.clock,
                bytes,
                index,
            },
        );
        self.used[tier] += bytes;
        let account = self.tenants.entry(id.0).or_default();
        account.share = quota;
        account.bytes += bytes;
        account.age[tier].insert(self.clock, id);
        // Each tenant may borrow unused capacity. On pressure, compare
        // the oldest item of each borrower before touching reserved space.
        while self.used[tier] > cache.capacity[tier] {
            let victim = self
                .tenants
                .values()
                .filter_map(|a| {
                    let (&clock, &k) = a.age[tier].first_key_value()?;
                    Some(((a.bytes <= a.share, clock), k))
                })
                .min_by_key(|(rank, _)| *rank);
            let Some((_, key)) = victim else {
                break;
            };
            if let Some(account) = self.tenants.get_mut(&key.0) {
                account.evictions += 1;
            }
            self.evict(key, &cache.root);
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
        let root = cfg
            .disk_cache_dir
            .as_deref()
            .unwrap_or(dir)
            .join("object-cache-v3")
            .join(cluster);
        let cache = Self {
            root,
            minimum_free_mib: cfg.minimum_free_mib,
            space: Default::default(),
            capacity: [
                (cfg.index_cache_mib as u64) << 20,
                (cfg.disk_cache_gib as u64) << 30,
            ],
            state: Default::default(),
        };
        // Reconstruct usage without trusting filenames or bytes as evidence
        // of a hit. Each hit is verified against the current signed manifest.
        if let Ok(list) = fs::read_dir(&cache.root) {
            let mut state = cache.state.lock();
            for sub in list.flatten() {
                let Ok(id) = sub.file_name().to_string_lossy().parse::<TenantId>() else {
                    continue;
                };
                if !sub.file_type().is_ok_and(|f| f.is_dir()) {
                    continue;
                }
                let Ok(entries) = fs::read_dir(sub.path()) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else { continue };
                    if !entry.file_type().is_ok_and(|f| f.is_file()) {
                        continue;
                    }
                    if name.starts_with(".pending-") {
                        let _ = fs::remove_file(entry.path());
                        continue;
                    }
                    if name.len() != 64 || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
                        continue;
                    }
                    let mut bytes = [0; 32];
                    for (b, s) in bytes.iter_mut().zip(name.as_bytes().as_chunks::<2>().0) {
                        *b = u8::from_str_radix(std::str::from_utf8(s).unwrap(), 16).unwrap();
                    }
                    if let Ok(meta) = entry.metadata() {
                        state.insert(&cache, Key(id, bytes), meta.len(), None, u64::MAX);
                    }
                }
            }
        }
        cache
    }
    pub fn index(&self, k: Key) -> Option<Arc<Index>> {
        self.state.lock().touch(k)?.index.clone()
    }
    pub fn insert_index(
        &self,
        k: Key,
        bytes: u64,
        v: Arc<Index>,
        quota: u64,
        enabled: &AtomicBool,
    ) {
        if bytes > self.capacity[0] {
            return;
        }
        let mut s = self.state.lock();
        if !enabled.load(Acquire) {
            return;
        }
        s.evict(k, &self.root);
        s.insert(self, k, bytes, Some(v), quota)
    }
    pub fn compressed(&self, k: Key, size: u64, hash: Hash) -> Option<Bytes> {
        let expected = self.state.lock().touch(k)?.bytes;
        let path = k.path(&self.root);
        if expected == size
            && fs::metadata(&path).is_ok_and(|m| m.len() == size)
            && let Ok(data) = fs::read(&path)
            && sha256(&data) == hash
        {
            return Some(Bytes::from(data));
        }
        self.state.lock().evict(k, &self.root);
        None
    }
    pub fn insert_block(&self, k: Key, data: &[u8], quota: u64, enabled: &AtomicBool) {
        let bytes = data.len() as u64;
        if bytes > self.capacity[1] || !enabled.load(Acquire) {
            return;
        }
        let path = k.path(&self.root);
        let dir = path.parent().unwrap();
        if fs::create_dir_all(dir).is_err()
            || self.space.check(dir, self.minimum_free_mib, bytes).is_err()
        {
            return;
        }
        let stage = dir.join(format!(".pending-{}", hex(&Id::new().bytes())));
        if fs::write(&stage, data).is_ok() {
            let mut s = self.state.lock();
            // Revocation and cache clearing may race the staging write.
            // Never publish bytes back into an already cleared namespace.
            if enabled.load(Acquire) {
                s.evict(k, &self.root);
                if fs::rename(&stage, path).is_ok() {
                    s.insert(self, k, bytes, None, quota);
                    return;
                }
            }
        }
        let _ = fs::remove_file(stage);
    }
    pub fn clear(&self, id: TenantId) -> Result<()> {
        let mut s = self.state.lock();
        for k in s
            .entries
            .keys()
            .filter(|k| k.0 == id)
            .copied()
            .collect::<Vec<_>>()
        {
            s.evict(k, &self.root);
        }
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
        self.state.lock().tenants.get(&id).map_or(0, |a| a.bytes)
    }
    pub fn metrics(&self, id: TenantId) -> (u64, u64) {
        self.state
            .lock()
            .tenants
            .get(&id)
            .map_or((0, 0), |a| (a.bytes.saturating_sub(a.share), a.evictions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
}

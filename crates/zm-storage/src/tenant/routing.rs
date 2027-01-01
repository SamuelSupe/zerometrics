//! Consistent-hash slot assignment (`ROUTING_VERSION = 5`) and shared HA logical projection.
use crate::model::{self, Point};
use crate::tenant::{Ha, TenantId};
use std::{borrow::Cow, collections::BTreeMap};

pub const ROUTING_VERSION: u8 = 5;

impl Ha {
    pub fn source<'a>(&self, key: &'a [u8]) -> Option<&'a str> {
        let s = model::label(key, &self.replica_label);
        (!s.is_empty() && !model::label(key, &self.cluster_label).is_empty()).then_some(s)
    }
    pub fn logical<'a>(&self, key: &'a [u8]) -> Cow<'a, [u8]> {
        if self.source(key).is_none() {
            return Cow::Borrowed(key);
        }
        let (mut out, mut at) = (Vec::with_capacity(key.len()), 0);
        let drop = self.replica_label.as_bytes();
        for (k, v) in model::label_bytes(key) {
            let end = at + 4 + k.len() + v.len();
            if k != drop {
                out.extend_from_slice(&key[at..end]);
            }
            at = end;
        }
        Cow::Owned(out)
    }
    pub fn start(&self, ts: i64) -> i64 {
        ts.saturating_sub(ts.rem_euclid(self.failover_timeout.as_millis() as i64))
    }
    pub fn resolve(&self, mut streams: Vec<(String, Vec<Point>)>) -> Vec<Point> {
        if streams.len() == 1 {
            return streams.pop().unwrap().1;
        }
        streams.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut owners = BTreeMap::new();
        for (i, (src, rows)) in streams.iter().enumerate() {
            if src.is_empty() {
                continue;
            }
            for r in rows {
                let b = owners.entry(self.start(r.ts)).or_insert((r.ts, i));
                *b = (*b).min((r.ts, i));
            }
        }
        let mut out = Vec::new();
        for (i, (src, rows)) in streams.into_iter().enumerate() {
            let keep = |p: &Point| src.is_empty() || owners[&self.start(p.ts)].1 == i;
            out.extend(rows.into_iter().filter(keep));
        }
        out.sort_unstable_by_key(|p| p.ts);
        out
    }
}

pub fn encode(ver: u8, tenant: TenantId, key: &[u8], ha: Option<&Ha>, mut put: impl FnMut(&[u8])) {
    put(&[ver]);
    put(&tenant.get().to_le_bytes());
    let skip = ha
        .filter(|h| h.source(key).is_some())
        .map(|h| h.replica_label.as_bytes());
    let (mut begin, mut pos) = (0, 0);
    for (k, v) in model::label_bytes(key) {
        let end = pos + 4 + k.len() + v.len();
        if k == b"quantile" || Some(k) == skip {
            put(&key[begin..pos]);
            begin = end;
        } else if k == model::NAME.as_bytes() {
            let mut val = v;
            while let Some(b) = val
                .strip_suffix(b"_count")
                .or_else(|| val.strip_suffix(b"_sum"))
            {
                val = b;
            }
            if val.len() != v.len() {
                let len = (val.len() as u16).to_le_bytes();
                [&key[begin..pos + 2], &len[..], k, val]
                    .into_iter()
                    .for_each(&mut put);
                begin = end;
            }
        }
        pos = end;
    }
    put(&key[begin..]);
}

fn slot(ver: u8, t: TenantId, k: &[u8], n: u32, buf: &mut Vec<u8>, ha: Option<&Ha>) -> u32 {
    buf.clear();
    encode(ver, t, k, ha, |b| buf.extend_from_slice(b));
    (xxhash_rust::xxh3::xxh3_64(buf) as u32) & (n - 1)
}
pub fn shard(t: TenantId, k: &[u8], n: u32, buf: &mut Vec<u8>) -> u32 {
    slot(ROUTING_VERSION, t, k, n, buf, None)
}
pub fn shard_for_layout(t: TenantId, k: &[u8], n: u32, buf: &mut Vec<u8>, ver: u8) -> u32 {
    slot(ver, t, k, n, buf, None)
}
pub fn group_shard(t: TenantId, k: &[u8], n: u32, buf: &mut Vec<u8>, ha: Option<&Ha>) -> u32 {
    slot(ROUTING_VERSION, t, k, n, buf, ha)
}

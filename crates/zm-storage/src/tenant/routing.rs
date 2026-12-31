//! Pure consistent-hash slot assignment (`ROUTING_VERSION = 5`).
//! Shared by both `zm-storage` (object restore/re-sharding) and `zm-cluster`
//! (gateway write routing & batching).
use crate::{
    model,
    tenant::{Ha, TenantId},
};

pub const ROUTING_VERSION: u8 = 5;

pub fn encode(
    version: u8,
    tenant: TenantId,
    key: &[u8],
    ha: Option<&Ha>,
    mut put: impl FnMut(&[u8]),
) {
    put(&[version]);
    put(&tenant.get().to_le_bytes());
    // Label lengths and byte order already match the routing contract.
    // Copy unchanged spans once, editing only the Summary projection.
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
            let mut value = v;
            while let Some(base) = value
                .strip_suffix(b"_count")
                .or_else(|| value.strip_suffix(b"_sum"))
            {
                value = base;
            }
            if value.len() != v.len() {
                put(&key[begin..pos + 2]);
                put(&(value.len() as u16).to_le_bytes());
                put(k);
                put(value);
                begin = end;
            }
        }
        pos = end;
    }
    put(&key[begin..]);
}

pub fn shard(tenant: TenantId, key: &[u8], count: u32, scratch: &mut Vec<u8>) -> u32 {
    shard_for_layout(tenant, key, count, scratch, ROUTING_VERSION)
}

pub fn shard_for_layout(
    tenant: TenantId,
    key: &[u8],
    count: u32,
    scratch: &mut Vec<u8>,
    version: u8,
) -> u32 {
    scratch.clear();
    encode(version, tenant, key, None, |bytes| {
        scratch.extend_from_slice(bytes)
    });
    (xxhash_rust::xxh3::xxh3_64(scratch) as u32) & (count - 1)
}

pub fn group_shard(
    tenant: TenantId,
    key: &[u8],
    count: u32,
    scratch: &mut Vec<u8>,
    ha: Option<&Ha>,
) -> u32 {
    if ha.is_none() {
        return shard(tenant, key, count, scratch);
    }
    scratch.clear();
    encode(ROUTING_VERSION, tenant, key, ha, |span| {
        scratch.extend_from_slice(span)
    });
    (xxhash_rust::xxh3::xxh3_64(scratch) as u32) & (count - 1)
}

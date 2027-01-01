//! Versioned, length-bounded bodies carried inside gRPC frames.
use super::{
    config::{NodeId, Shard},
    ring::Route,
};
use crate::model::Point;
use crate::storage::object::{Operation, transfer::Piece};
use crate::storage::{Contribution, Outcome, SelectionLimit};
use crate::tenant::{Record, TenantId, auth::Grant};
use anyhow::Result;
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

pub use crate::codec::{Digest, Id, Meta, Order, buffer, decode, encode, encode_into, sha256};

pub const STALE_WRITE: &str = "write version is stale or fenced";
pub const WINDOW_VERSION: u32 = 1;
pub const WINDOW_INPUTS_VERSION: u32 = 2;
pub const WINDOW_FOLD_VERSION: u32 = 3;
pub const WINDOW_FOLD_INPUTS_VERSION: u32 = 4;
pub const WINDOW_PARTIAL_FOLD_VERSION: u32 = 5;
pub const WINDOW_PARTIAL_FOLD_INPUTS_VERSION: u32 = 6;

pub fn window_inputs_only(v: u32) -> bool {
    matches!(v, 2 | 4 | 6)
}
pub fn window_folded(v: u32) -> bool {
    matches!(v, 3 | 4)
}
pub fn window_partial_folded(v: u32) -> bool {
    matches!(v, 5 | 6)
}
pub fn slot_bitset_len(slots: Shard) -> usize {
    (slots as usize).div_ceil(8)
}
pub fn bitset_set(bits: &mut [u8], slot: Shard) {
    if let Some(b) = bits.get_mut(slot as usize / 8) {
        *b |= 1u8 << (slot & 7);
    }
}
pub fn bitset_has(bits: &[u8], slot: Shard) -> bool {
    let i = slot as usize;
    bits.get(i / 8).is_some_and(|b| (b & (1u8 << (i & 7))) != 0)
}
pub fn bitset_iter(bits: &[u8], limit: Shard) -> impl Iterator<Item = Shard> + '_ {
    bits.iter().enumerate().flat_map(move |(i, &b)| {
        (0..8u32).filter_map(move |bit| {
            let s = (i * 8) as Shard + bit;
            (s < limit && (b & (1u8 << bit)) != 0).then_some(s)
        })
    })
}
pub fn bitset_count(bits: &[u8], limit: Shard) -> usize {
    bitset_iter(bits, limit).count()
}
pub fn vector_ticket_id(vec_id: Id, shard: Shard) -> Id {
    Id(vec_id.0.wrapping_add(u64::from(shard) + 1), vec_id.1)
}
pub fn watermark_tag(policy: u64, range_epoch: u64) -> u64 {
    ((policy & 0xFFFF_FFFF) << 32) | ((range_epoch & 0x7FFF_FFFF) << 1) | 1
}
pub fn watermark_policy_matches(tag: u64, policy: u64) -> bool {
    (tag & 1) == 1 && (tag >> 32) == (policy & 0xFFFF_FFFF)
}
pub fn check_metadata(values: &Meta) -> Result<()> {
    let o = bincode::DefaultOptions::new().with_fixint_encoding();
    let max = (super::config::FRAME - 4096) as u64;
    anyhow::ensure!(
        o.serialized_size(values)? <= max,
        crate::storage::WriteError::MetadataTooLarge
    );
    Ok(())
}

macro_rules! wire_struct {
    ($($(#[$a:meta])* struct $n:ident { $($(#[$fa:meta])* $f:ident: $t:ty),+ $(,)? })+) => {
        $($(#[$a])* #[derive(Debug, Serialize, Deserialize)] pub struct $n { $($(#[$fa])* pub $f: $t),+ })+
    };
}
macro_rules! wire_enum {
    ($($(#[$a:meta])* enum $n:ident { $($v:ident $(($($(#[$ta:meta])* $tt:ty),+))? $({ $($(#[$fa:meta])* $f:ident: $ft:ty),+ $(,)? })?),+ $(,)? })+) => {
        $($(#[$a])* #[derive(Debug, Serialize, Deserialize)] pub enum $n { $($v $(($($(#[$ta])* $tt),+))? $({ $($(#[$fa])* $f: $ft),+ })?),+ })+
    };
}

wire_struct! {
    #[derive(Clone)] struct Chunk { tenant: TenantId, dictionary: u64, shard: Shard, id: Id, sequence: u32, logical: u32, digest: Digest, #[serde(with = "buffer")] payload: Vec<u8> }
    #[derive(Clone)] struct Write { grant: Grant, chunk: Arc<Chunk>, handoff: Option<Vec<NodeId>>, received: i64, epoch: u64, policy: u64 }
    #[derive(Clone)] struct Open { grant: Grant, id: Id, shard: Shard, epoch: u64, policy: u64 }
    #[derive(Clone, PartialEq, Eq)] struct Ticket { grant: Grant, shard: Shard, epoch: u64, policy: u64, applied: u64, id: Id }
    #[derive(Clone, Default)] struct Row { order: Order, #[serde(with = "buffer")] key: Vec<u8>, column_points: u32, #[serde(with = "buffer")] body: Vec<u8> }
    #[derive(Clone)] struct Fold { digest: Digest, rows: u64, #[serde(with = "buffer")] data: Vec<u8> }
    #[derive(Default)] struct ScanResult {
        #[serde(skip)] fold: Option<Box<Fold>>, #[serde(skip)] storage: String,
        coverage: Vec<Ticket>, rows: Vec<Row>, archives: Vec<Vec<u8>>, matched: u64, charge: u64,
        metadata: Meta, derived: Vec<Vec<u8>>, windows: Vec<(Vec<u8>, Vec<Point>)>,
        partials: Vec<(Order, Contribution)>, fallback: bool, window_costs: Vec<(Shard, u64, u64)>,
        proofs: Vec<(Shard, Digest)>, sources: Vec<Source>,
    }
    #[derive(Clone)] struct Source { #[serde(with = "buffer")] key: Vec<u8>, order: Order, prefix: Option<Point>, points: Vec<Point>, floor: i64, count: u32, #[serde(with = "buffer")] packed: Vec<u8> }
    #[derive(Clone, Default)] struct Load {
        writes: u64, reads: u64, series: u64, points: u64, head_bytes: u64, log_bytes: u64, image_bytes: u64,
        applied: u64, checkpoint: u64, blocked: bool, empty_inventory: bool, retention_waiting: bool, damaged: bool,
        #[serde(default)] range_watermarks: BTreeMap<TenantId, (u64, i64)>,
    }
    #[derive(Clone, Default)] struct Health {
        clock_skewed: bool, origin: Option<Digest>, pending_deletes: u64, pending_purges: Vec<TenantId>,
        volume: Id, node: NodeId, software: String, format: u32, revision: u64, previous_revision: Option<u64>,
        used: u64, capacity: u64, slots: BTreeMap<Shard, Load>, checksums_failed: u64, checkpointing: usize, memory: u64,
    }
    #[derive(Clone, PartialEq, Eq)] struct Image { hash: Digest, size: u64, index: u64, shard: Shard }
}

wire_enum! {
    #[derive(Clone)] enum RepairBlock { Data(#[serde(with = "buffer")] Vec<u8>), CopyLocal(Digest) }
    #[derive(Clone)] enum Command {
        Write { write: Write, at: i64 }, Install { tenant: TenantId, version: u64, metadata: Arc<Meta> },
        Maintenance { tenant: TenantId, at: i64, expiry_limit: i64 }, Barrier(Box<Record>),
        ClearTenant { through: u64, tenant: TenantId, epoch: u64 }, Archive(Box<Operation>), Indexed { write: Write, at: i64 },
    }
    #[derive(Clone)] enum Scan {
        Raw { matchers: Vec<u8>, lo: i64, hi: i64 }, Window { version: u32, plan: Vec<u8> },
        Labels { selectors: Vec<String>, lo: i64, hi: i64 }, Metadata, Archive, Usage,
        LabelNames { selectors: Vec<String>, lo: i64, hi: i64 }, LabelValues { name: String, selectors: Vec<String>, lo: i64, hi: i64 },
    }
    #[derive(Clone)] enum Patch {
        Route(Route), Record(Box<Record>), Metadata { tenant: TenantId, version: u64, values: Meta }, Purge { tenant: TenantId, epoch: u64 },
    }
    #[derive(Clone)] enum Call {
        Publish(super::publication::Change), QueryReport { grant: Grant, cancel: Option<String> },
        PutMetadata { grant: Grant, order: Order, values: Meta }, ReadMetadata { grant: Grant },
        Schema { tenant: TenantId }, MergeSchema { tenant: TenantId, values: super::metadata::Values },
        BackupBarrier(super::archive::Barrier), Capture { stamp: super::archive::Backup, revision: u64 },
        Thaw { id: Id }, DropCapture { id: Id }, Inventory { id: Id, slot: Shard },
        BackupData { id: Id, slot: Shard, tenant: TenantId, offset: u64 }, Status, Checkpoint { shards: Vec<Shard> },
        Deletion { grant: Grant, shards: Vec<Shard> }, WriteBatch(Vec<Write>),
        OpenRead { parts: Vec<Open>, now: i64 }, CloseRead { grant: Grant, tickets: Vec<Id> },
        Scan { tickets: Vec<Ticket>, spec: Scan, bytes: u64, series: u64 }, RetainRepair { id: Id },
        Inspect { revision: u64, shard: Shard, id: Id }, Fetch { id: Id, tenant: TenantId, offset: u64, known: Option<Digest> },
        Upload { id: Id, tenant: TenantId, part: Piece, offset: u64, block: RepairBlock },
        Replace { id: Id, shard: Shard, revision: u64, parts: BTreeMap<TenantId, Piece> },
        Release { id: Id, handoff: bool, recheck: bool, verified_at: Option<i64> },
        OpenVector { grant: Grant, id: Id, epoch: u64, policy: u64, now: i64, #[serde(with = "buffer")] slots: Vec<u8> },
        CloseVector { grant: Grant, id: Id },
        ScanVector { grant: Grant, id: Id, epoch: u64, policy: u64, #[serde(with = "buffer")] slots: Vec<u8>, spec: Scan, bytes: u64, series: u64 },
    }
    enum Reply {
        Schema(Box<super::metadata::Values>), Done, Error(String), Status(Box<Health>), Written(Outcome), Quota,
        Blockers(Vec<String>), Batch(Vec<Reply>), Ticket(Ticket), Empty { id: Id, shard: Shard }, Rows(Box<ScanResult>),
        Rebudget(SelectionLimit), Offset(u64), Data(#[serde(with = "buffer")] Vec<u8>), Pending, Corrupt,
        Inventory(BTreeMap<TenantId, Piece>), Unchanged, Folded(Box<ScanResult>, Box<Fold>),
        VectorOpen { id: Id, #[serde(with = "buffer")] live: Vec<u8>, #[serde(with = "buffer")] empty: Vec<u8>, error: Option<String> },
        VectorRows { result: Box<ScanResult>, fold: Option<Box<Fold>>, #[serde(with = "buffer")] covered: Vec<u8> },
    }
}
impl RepairBlock {
    pub fn transmitted(&self) -> usize {
        match self {
            Self::Data(d) => d.len(),
            Self::CopyLocal(_) => 0,
        }
    }
}
pub type Answer = std::result::Result<Reply, String>;

//! Versioned, length-bounded bodies carried inside the gRPC frames. No sample
//! or histogram is converted to a JSON number on a cluster data path.
use super::{
    config::{NodeId, Shard},
    ring::Route,
};
use crate::storage::Outcome;
use crate::tenant::{TenantId, auth::Grant};
use anyhow::Result;
use bincode::Options;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub use crate::codec::{Digest, Id, Meta, Order, buffer, decode, encode, encode_into, sha256};

pub const STALE_WRITE: &str = "write version is stale or fenced";
pub const WINDOW_VERSION: u32 = 1;
// Same selector and ordered input proofs, with no evaluated window body.
// A peer without this option returns the existing raw-scan fallback.
pub const WINDOW_INPUTS_VERSION: u32 = 2;
// A node with every slot can reduce in the exact global series order.
// Only selectors explicitly asking for these versions accept Folded.
pub const WINDOW_FOLD_VERSION: u32 = 3;
pub const WINDOW_FOLD_INPUTS_VERSION: u32 = 4;
// 4+ node partial fold pushdown: each node holds a subset of slots and folds
// associative/commutative aggregations (min/max/count/group) locally per slot,
// returning one 32-byte per-slot input proof digest instead of per-series rows.
pub const WINDOW_PARTIAL_FOLD_VERSION: u32 = 5;
pub const WINDOW_PARTIAL_FOLD_INPUTS_VERSION: u32 = 6;
pub fn window_inputs_only(version: u32) -> bool {
    matches!(
        version,
        WINDOW_INPUTS_VERSION | WINDOW_FOLD_INPUTS_VERSION | WINDOW_PARTIAL_FOLD_INPUTS_VERSION
    )
}
pub fn window_folded(version: u32) -> bool {
    matches!(version, WINDOW_FOLD_VERSION | WINDOW_FOLD_INPUTS_VERSION)
}
pub fn window_partial_folded(version: u32) -> bool {
    matches!(
        version,
        WINDOW_PARTIAL_FOLD_VERSION | WINDOW_PARTIAL_FOLD_INPUTS_VERSION
    )
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RepairBlock {
    Data(#[serde(with = "buffer")] Vec<u8>),
    CopyLocal(Digest),
}
impl RepairBlock {
    pub fn transmitted(&self) -> usize {
        match self {
            Self::Data(data) => data.len(),
            Self::CopyLocal(_) => 0,
        }
    }
}

pub fn check_metadata(values: &Meta) -> Result<()> {
    // Leave space for the version and envelope of both the initial directory
    // proposal and the subsequent full-dictionary install on each data shard.
    let size = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .serialized_size(values)?;
    anyhow::ensure!(
        size <= (super::config::FRAME - 4096) as u64,
        crate::storage::WriteError::MetadataTooLarge
    );
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Chunk {
    pub tenant: TenantId,
    pub dictionary: u64,
    pub shard: Shard,
    pub id: Id,
    pub sequence: u32,
    pub logical: u32,
    pub digest: Digest,
    #[serde(with = "buffer")]
    pub payload: Vec<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Write {
    pub grant: Grant,
    pub chunk: Chunk,
    /// Only a precomputed backup may retain a hint for these exact owners.
    pub handoff: Option<Vec<NodeId>>,
    pub received: i64,
    pub epoch: u64,
    pub policy: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Write {
        write: Write,
        at: i64,
    },
    Install {
        tenant: TenantId,
        version: u64,
        metadata: std::sync::Arc<Meta>,
    },

    Maintenance {
        tenant: TenantId,
        at: i64,
        expiry_limit: i64,
    },
    Barrier(Box<crate::tenant::Record>),
    ClearTenant {
        through: u64,
        tenant: TenantId,
        epoch: u64,
    },
    Archive(Box<crate::storage::object::Operation>),
    // Storage-only log variant. Never a gateway or management command.
    Indexed {
        write: Write,
        at: i64,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Open {
    pub grant: Grant,
    pub id: Id,
    pub shard: Shard,
    pub epoch: u64,
    pub policy: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Ticket {
    pub grant: Grant,
    pub shard: Shard,
    pub epoch: u64,
    pub policy: u64,
    pub applied: u64,
    pub id: Id,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Scan {
    Raw {
        matchers: Vec<u8>,
        lo: i64,
        hi: i64,
    },
    Window {
        version: u32,
        plan: Vec<u8>,
    },
    Labels {
        selectors: Vec<String>,
        lo: i64,
        hi: i64,
    },
    Metadata,
    Archive,
    Usage,
    LabelNames {
        selectors: Vec<String>,
        lo: i64,
        hi: i64,
    },
    LabelValues {
        name: String,
        selectors: Vec<String>,
        lo: i64,
        hi: i64,
    },
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Row {
    pub order: Order,
    #[serde(with = "buffer")]
    pub key: Vec<u8>,
    // Zero uses the standard bridge or window body. Nonzero counts are
    // exact logical lengths for a sequence of plain storage columns.
    pub column_points: u32,
    // The window plan
    // distinguishes dense float lanes from sparse (step, value) pairs.
    #[serde(with = "buffer")]
    pub body: Vec<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fold {
    pub digest: Digest,
    pub rows: u64,
    #[serde(with = "buffer")]
    pub data: Vec<u8>,
}
#[derive(Default, Debug, Serialize, Deserialize)]
pub struct ScanResult {
    // Sent separately in Reply::Folded. Preserve the original Rows layout
    // for older selectors, raw reads, and the fallback response.
    #[serde(skip)]
    pub fold: Option<Box<Fold>>,
    // The reader supplies the authenticated endpoint name for diagnostics.
    #[serde(skip)]
    pub storage: String,
    pub coverage: Vec<Ticket>,
    pub rows: Vec<Row>,
    pub archives: Vec<Vec<u8>>,
    pub matched: u64,
    pub charge: u64,
    pub metadata: Meta,
    pub derived: Vec<Vec<u8>>,
    pub windows: Vec<(Vec<u8>, Vec<crate::model::Point>)>,
    pub partials: Vec<(Order, crate::storage::Contribution)>,
    pub fallback: bool,
    pub window_costs: Vec<(Shard, u64, u64)>,
    pub proofs: Vec<(Shard, Digest)>,
    pub sources: Vec<Source>,
}

/// A storage-local dictionary ID never crosses a replica boundary.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Source {
    #[serde(with = "buffer")]
    pub key: Vec<u8>,
    pub order: Order,
    pub prefix: Option<crate::model::Point>,
    pub points: Vec<crate::model::Point>,
    pub floor: i64,
    pub count: u32,
    #[serde(with = "buffer")]
    pub packed: Vec<u8>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Load {
    pub writes: u64,
    pub reads: u64,
    pub series: u64,
    pub points: u64,
    pub head_bytes: u64,
    pub log_bytes: u64,
    pub image_bytes: u64,
    pub applied: u64,
    pub checkpoint: u64,
    pub blocked: bool,
    pub empty_inventory: bool,
    pub retention_waiting: bool,
    pub damaged: bool,
    /// Per-tenant `(policy_version, unchanged_before_ms)` safe immutable range watermark.
    #[serde(default)]
    pub range_watermarks: BTreeMap<TenantId, (u64, i64)>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Health {
    pub clock_skewed: bool,
    pub origin: Option<Digest>,
    pub pending_deletes: u64,
    pub pending_purges: Vec<TenantId>,
    pub volume: Id,
    pub node: NodeId,
    pub software: String,
    pub format: u32,
    pub revision: u64,
    pub previous_revision: Option<u64>,
    pub used: u64,
    pub capacity: u64,
    pub slots: BTreeMap<Shard, Load>,
    pub checksums_failed: u64,
    pub checkpointing: usize,
    pub memory: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Patch {
    Route(Route),
    Record(Box<crate::tenant::Record>),
    Metadata {
        tenant: TenantId,
        version: u64,
        values: Meta,
    },
    Purge {
        tenant: TenantId,
        epoch: u64,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Image {
    pub hash: Digest,
    pub size: u64,
    pub index: u64,
    pub shard: Shard,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Call {
    Publish(super::publication::Change),
    QueryReport {
        grant: Grant,
        cancel: Option<String>,
    },
    PutMetadata {
        grant: Grant,
        order: Order,
        values: Meta,
    },
    ReadMetadata {
        grant: Grant,
    },
    Schema {
        tenant: TenantId,
    },
    MergeSchema {
        tenant: TenantId,
        values: super::metadata::Values,
    },
    BackupBarrier(super::archive::Barrier),
    Capture {
        stamp: super::archive::Backup,
        revision: u64,
    },
    Thaw {
        id: Id,
    },
    DropCapture {
        id: Id,
    },
    Inventory {
        id: Id,
        slot: Shard,
    },
    BackupData {
        id: Id,
        slot: Shard,
        tenant: TenantId,
        offset: u64,
    },
    Status,
    Checkpoint {
        shards: Vec<Shard>,
    },
    Deletion {
        grant: Grant,
        shards: Vec<Shard>,
    },
    WriteBatch(Vec<Write>),
    OpenRead {
        parts: Vec<Open>,
        now: i64,
    },
    CloseRead {
        grant: Grant,
        tickets: Vec<Id>,
    },
    Scan {
        tickets: Vec<Ticket>,
        spec: Scan,
        bytes: u64,
        series: u64,
    },
    RetainRepair {
        id: Id,
    },
    Inspect {
        revision: u64,
        shard: Shard,
        id: Id,
    },
    Fetch {
        id: Id,
        tenant: TenantId,
        offset: u64,
        known: Option<Digest>,
    },
    Upload {
        id: Id,
        tenant: TenantId,
        part: crate::storage::object::transfer::Piece,
        offset: u64,
        block: RepairBlock,
    },
    Replace {
        id: Id,
        shard: Shard,
        revision: u64,
        parts: BTreeMap<TenantId, crate::storage::object::transfer::Piece>,
    },
    Release {
        id: Id,
        handoff: bool,
        recheck: bool,
        verified_at: Option<i64>,
    },
}
#[derive(Debug, Serialize, Deserialize)]
pub enum Reply {
    Schema(Box<super::metadata::Values>),
    Done,
    Error(String),
    Status(Box<Health>),
    Written(Outcome),
    Quota,
    Blockers(Vec<String>),
    Batch(Vec<Reply>),
    Ticket(Ticket),
    Empty { id: Id, shard: Shard },
    Rows(Box<ScanResult>),
    Rebudget(crate::storage::SelectionLimit),
    Offset(u64),
    Data(#[serde(with = "buffer")] Vec<u8>),
    Pending,
    Corrupt,
    Inventory(BTreeMap<TenantId, crate::storage::object::transfer::Piece>),
    Unchanged,
    Folded(Box<ScanResult>, Box<Fold>),
}
pub type Answer = std::result::Result<Reply, String>;

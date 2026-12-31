//! Independent logical backups. A file is a sequence of bounded, compressed
//! frames for exactly one tenant and shard. No WAL, storage image or credentials
//! enter the export. The SHA-256 root is the external backup identifier.
mod export;
mod legacy;
mod reconcile;
pub use reconcile::merge;
mod restore;
mod stage;
use super::{Hash, Reference, format::Column};
use crate::{
    codec::{self as wire, Meta, Order, Orders, file_hash, hex_name},
    model::Point,
    storage::{head::Last, journal},
    tenant::{Identity, Record, TenantId},
};
use anyhow::{Context, Result, ensure};
pub use restore::{install, install_scoped};
use serde::{Deserialize, Serialize};
pub use stage::Stage;
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
};
use tempfile::TempDir;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Piece {
    pub size: u64,
    pub digest: Hash,
}
impl Piece {
    pub fn inspect(path: &Path) -> Result<Self> {
        let m = path.symlink_metadata()?;
        ensure!(m.is_file() && m.len() > 0, "missing tenant backup file");
        Ok(Self {
            size: m.len(),
            digest: file_hash(path)?,
        })
    }
    pub fn verify(&self, path: &Path) -> Result<()> {
        ensure!(
            self == &Self::inspect(path)?,
            "tenant backup digest mismatch"
        );
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
struct Root<R = Record> {
    version: u32,
    cluster: String,
    record: R,
    replicated: bool,
    at: i64,
    shards: Vec<Piece>,
}
pub struct Bundle {
    dir: PathBuf,
    root: Root,
    pub digest: Hash,
}
impl Bundle {
    pub fn retained(dir: &Path, tenant: TenantId) -> Result<bool> {
        if !dir.try_exists()? {
            return Ok(false);
        }
        for item in fs::read_dir(dir)? {
            let item = item?;
            let name = item.file_name();
            if Stage::matches(&name, tenant) {
                return Ok(true);
            }
            let Some(key) = name
                .to_str()
                .filter(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
            else {
                continue;
            };
            let data = fs::read(item.path().join("ROOT"))?;
            ensure!(
                hex_name(&wire::sha256(&data)) == key,
                "unverified backup root"
            );
            if Root::read(&data)?.record.id() == tenant {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub fn part(dir: &Path, shard: u32) -> PathBuf {
        dir.join(format!("{shard:08x}.zmt"))
    }
    pub fn finish(
        stage: Stage,
        cluster: String,
        record: Record,
        at: i64,
        shards: u32,
        replicated: bool,
    ) -> Result<String> {
        let root = Root {
            version: 4,
            cluster,
            record,
            at,
            replicated,
            shards: (0..shards)
                .map(|s| Piece::inspect(&Self::part(stage.path(), s)))
                .collect::<Result<_>>()?,
        };
        for s in 0..shards {
            let header = read_header(&mut BufReader::new(File::open(Self::part(
                stage.path(),
                s,
            ))?))?;
            root.check(&header, s)?;
        }
        let data = wire::encode(&root)?;
        let key = hex_name(&wire::sha256(&data));
        journal::atomic_file(stage.path(), "ROOT", |f| {
            f.write_all(&data)?;
            Ok(())
        })?;
        let parent = stage.path().parent().context("missing backup volume")?;
        let path = parent.join(&key);
        fs::rename(stage.path(), &path)?;
        journal::sync_dir(parent)?;
        Self::open(parent, &key, root.record.id())?;
        Ok(key)
    }
    pub fn open(dir: &Path, key: &str, source: TenantId) -> Result<Self> {
        ensure!(
            key.len() == 64 && key.bytes().all(|v| v.is_ascii_hexdigit()),
            "invalid backup id"
        );
        let dir = dir.join(key);
        let data = fs::read(dir.join("ROOT"))?;
        let digest = wire::sha256(&data);
        ensure!(hex_name(&digest) == key, "tenant backup root mismatch");
        let root = Root::read(&data)?;
        ensure!(
            root.record.id() == source
                && root.shards.len().is_power_of_two()
                && root.shards.len() <= 4096
                && (root.replicated || root.shards.len() == 1),
            "wrong tenant backup"
        );
        for (s, piece) in root.shards.iter().enumerate() {
            piece.verify(&Self::part(&dir, s as u32))?;
        }
        Ok(Self { dir, root, digest })
    }
    pub fn record(&self) -> &Record {
        &self.root.record
    }
}
impl Root {
    fn read(bytes: &[u8]) -> Result<Self> {
        let version = u32::from_le_bytes(bytes.get(..4).context("short backup root")?.try_into()?);
        match version {
            3 => legacy::read(bytes),
            4 => wire::decode(bytes),
            _ => anyhow::bail!("unsupported tenant backup version"),
        }
    }

    fn check(&self, header: &Header, shard: u32) -> Result<()> {
        ensure!(
            header.identity.cluster == self.cluster
                && header.identity.tenant == self.record.id()
                && header.identity.dictionary == self.record.dictionary
                && header.identity.shard == shard
                && header.replicated == self.replicated
                && header.policy == self.record.policy_version,
            "tenant backup scope mismatch"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Header {
    identity: Identity,
    replicated: bool,
    policy: u64,
    metadata: Meta,
    retained: i64,
    sealed: i64,
    series: u32,
}
#[derive(Serialize, Deserialize)]
struct Series {
    #[serde(with = "wire::buffer")]
    key: Vec<u8>,
    order: Order,
    last: Last,
    boundary: Option<Point>,
    points: Vec<Point>,
}
impl Series {
    // Keep exports and merged copies on the same frame boundaries even
    // when the number of available replicas changes between inspections.
    fn frame_bytes(&self) -> usize {
        self.key.len()
            + self
                .points
                .iter()
                .map(|p| 32 + p.detail.len())
                .sum::<usize>()
    }
}
#[derive(Serialize, Deserialize)]
enum Frame {
    Start(Header),
    Rows(Vec<Series>),
    Window {
        tier: String,
        end: i64,
        remote: bool,
        columns: Vec<Column>,
    },
    Object(Box<Reference>),
    End,
}
// The digest covers frame boundaries too. Both freshly exported and
// merged windows begin with an explicit coverage marker (even when empty),
// followed by the same bounded column batches regardless of storage tier.
struct WindowFrames {
    tier: String,
    end: i64,
    remote: bool,
    columns: Vec<Column>,
    bytes: usize,
}
impl WindowFrames {
    fn begin(out: &mut impl Write, tier: &str, end: i64, remote: bool) -> Result<Self> {
        let mut frames = Self {
            tier: tier.to_owned(),
            end,
            remote,
            columns: Vec::new(),
            bytes: 0,
        };
        frames.emit(out)?;
        Ok(frames)
    }
    fn emit(&mut self, out: &mut impl Write) -> Result<()> {
        self.bytes = 0;
        write_frame(
            out,
            &Frame::Window {
                tier: self.tier.clone(),
                end: self.end,
                remote: self.remote,
                columns: std::mem::take(&mut self.columns),
            },
        )
    }
    fn push(&mut self, out: &mut impl Write, column: Column) -> Result<()> {
        self.bytes += column.key.len() + column.data.len();
        self.columns.push(column);
        if self.bytes >= 1 << 20 {
            self.emit(out)?;
        }
        Ok(())
    }
    fn finish(mut self, out: &mut impl Write) -> Result<()> {
        if !self.columns.is_empty() {
            self.emit(out)?;
        }
        Ok(())
    }
}
const MAX_FRAME: usize = 256 << 20;
fn write_frame(out: &mut impl Write, frame: &Frame) -> Result<()> {
    let plain = wire::encode(frame)?;
    ensure!(plain.len() <= MAX_FRAME, "oversized tenant backup frame");
    let packed = lz4_flex::block::compress_prepend_size(&plain);
    out.write_all(&u32::try_from(packed.len())?.to_le_bytes())?;
    out.write_all(&packed)?;
    Ok(())
}
fn read_frame(input: &mut impl Read) -> Result<Frame> {
    let mut len = [0; 4];
    input.read_exact(&mut len)?;
    let size = u32::from_le_bytes(len) as usize;
    ensure!(
        (4..=MAX_FRAME + (2 << 20)).contains(&size),
        "bad tenant frame size"
    );
    let mut data = vec![0; size];
    input.read_exact(&mut data)?;
    ensure!(
        u32::from_le_bytes(data[..4].try_into()?) as usize <= MAX_FRAME,
        "oversized tenant frame"
    );
    wire::decode(&lz4_flex::block::decompress_size_prepended(&data)?)
}
fn read_header(input: &mut impl Read) -> Result<Header> {
    let Frame::Start(h) = read_frame(input)? else {
        anyhow::bail!("missing tenant backup header")
    };
    Ok(h)
}
fn check_end(input: &mut impl BufRead) -> Result<()> {
    ensure!(input.fill_buf()?.is_empty(), "trailing tenant backup data");
    Ok(())
}

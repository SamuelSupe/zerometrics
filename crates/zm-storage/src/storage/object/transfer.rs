//! Logical tenant backups: framing, staging, export, resharded restore, and replica merge.
use super::{
    Hash, Header as ObjHeader, Pool, Reference,
    format::{self, Column},
    ms, parse_hex32,
};
use crate::codec::{self as wire, Meta, Order, Orders, file_hash, hex_name};
use crate::config::{Config, Tier};
use crate::history::history;
use crate::model::{self, MetricKind, Point};
use crate::storage::{
    Database, Snapshot,
    checkpoint::{self, Manifest},
    dictionary,
    head::{Last, LatestSummary},
    journal::{self, Journal},
    rollup::StoredTier,
    segment::{self, Buffers},
};
use crate::tenant::{Identity, Record, TenantId, routing};
use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use parking_lot::RwLock;
use redb::{Database as Redb, Durability, ReadableTable, ReadableTableMetadata, TableDefinition};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::{
    ffi::OsStr,
    mem,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
};
use tempfile::TempDir;

const MAX_FRAME: usize = super::MAX_OBJECT_BYTES;
const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");
const IDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("ids");
const WINDOWS: TableDefinition<(&str, i64, &[u8]), &[u8]> = TableDefinition::new("windows");

macro_rules! rget {
    ($t:expr, $k:expr) => {
        $t.get($k)?.map(|v| wire::decode(v.value())).transpose()?
    };
}
macro_rules! rput {
    ($t:expr, $k:expr, $v:expr) => {
        $t.insert($k, wire::encode(&$v)?.as_slice())?
    };
}
macro_rules! rpush {
    ($t:expr, $k:expr, $v:expr) => {{
        let mut l: Vec<_> = rget!($t, $k).unwrap_or_default();
        l.push($v);
        rput!($t, $k, l);
    }};
}

pub struct Stage {
    temp: TempDir,
    _lease: File,
}
impl Stage {
    fn prefix(tenant: TenantId) -> String {
        format!(".zm-transfer-v3-{tenant}-")
    }
    fn matches(name: &OsStr, tenant: TenantId) -> bool {
        let pfx = Self::prefix(tenant);
        name.to_str()
            .and_then(|s| s.strip_prefix(&pfx))
            .is_some_and(|s| s.len() == 16 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
    }
    fn lock_and_sweep(root: &Path, tenant: TenantId) -> Result<File> {
        let guard = File::open(root)?;
        guard.lock_exclusive()?;
        for item in fs::read_dir(root)? {
            let item = item?;
            if !Self::matches(&item.file_name(), tenant) {
                continue;
            }
            let path = item.path();
            let res: Result<()> = (|| {
                ensure!(
                    path.symlink_metadata()?.is_dir(),
                    "unexpected transfer stage"
                );
                match File::open(&path)?.try_lock_exclusive() {
                    Ok(()) => fs::remove_dir_all(&path)?,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => (),
                    Err(e) => return Err(e.into()),
                }
                Ok(())
            })();
            if let Err(e) = res
                && !e
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::NotFound)
            {
                return Err(e);
            }
        }
        Ok(guard)
    }
    pub fn sweep(root: &Path, tenant: TenantId) -> Result<()> {
        if root.try_exists()? {
            Self::lock_and_sweep(root, tenant)?;
            journal::sync_dir(root)?;
        }
        Ok(())
    }
    pub fn begin(root: &Path, tenant: TenantId) -> Result<Self> {
        fs::create_dir_all(root)?;
        let _g = Self::lock_and_sweep(root, tenant)?;
        let pfx = Self::prefix(tenant);
        let temp = tempfile::Builder::new()
            .prefix(&pfx)
            .rand_bytes(16)
            .tempdir_in(root)?;
        let _lease = File::open(temp.path())?;
        _lease.lock_exclusive()?;
        Ok(Self { temp, _lease })
    }
    pub fn path(&self) -> &Path {
        self.temp.path()
    }
}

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
struct Root {
    version: u32,
    cluster: String,
    record: Record,
    replicated: bool,
    at: i64,
    shards: Vec<Piece>,
}
impl Root {
    fn load(dir: &Path, key: &str) -> Result<(Self, Hash)> {
        let data = fs::read(dir.join("ROOT"))?;
        let digest = wire::sha256(&data);
        ensure!(hex_name(&digest) == key, "tenant backup root mismatch");
        let ver = u32::from_le_bytes(data.get(..4).context("short backup root")?.try_into()?);
        ensure!(ver == 4, "unsupported tenant backup version");
        Ok((wire::decode(&data)?, digest))
    }
    fn check(&self, h: &Header, shard: u32) -> Result<()> {
        let a = h.identity.cluster == self.cluster && h.identity.tenant == self.record.id();
        let b = h.identity.dictionary == self.record.dictionary && h.identity.shard == shard;
        let ok =
            a && b && h.replicated == self.replicated && h.policy == self.record.policy_version;
        ensure!(ok, "tenant backup scope mismatch");
        Ok(())
    }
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
            let Some(k) = name.to_str().filter(|v| parse_hex32(v).is_some()) else {
                continue;
            };
            if Root::load(&item.path(), k)?.0.record.id() == tenant {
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
        let p = |s| Self::part(stage.path(), s);
        let parts = (0..shards)
            .map(|s| Piece::inspect(&p(s)))
            .collect::<Result<_>>()?;
        let root = Root {
            version: 4,
            cluster,
            record,
            at,
            replicated,
            shards: parts,
        };
        for s in 0..shards {
            let mut f = BufReader::new(File::open(p(s))?);
            root.check(&read_header(&mut f)?, s)?;
        }
        let data = wire::encode(&root)?;
        let key = hex_name(&wire::sha256(&data));
        journal::atomic_file(stage.path(), "ROOT", |f| Ok(f.write_all(&data)?))?;
        let parent = stage.path().parent().context("missing backup volume")?;
        fs::rename(stage.path(), parent.join(&key))?;
        journal::sync_dir(parent)?;
        Self::open(parent, &key, root.record.id())?;
        Ok(key)
    }
    pub fn open(dir: &Path, key: &str, source: TenantId) -> Result<Self> {
        ensure!(parse_hex32(key).is_some(), "invalid backup id");
        let dir = dir.join(key);
        let (root, digest) = Root::load(&dir, key)?;
        let n = root.shards.len();
        let ok = root.record.id() == source
            && n.is_power_of_two()
            && n <= 4096
            && (root.replicated || n == 1);
        ensure!(ok, "wrong tenant backup");
        for (s, p) in root.shards.iter().enumerate() {
            p.verify(&Self::part(&dir, s as u32))?;
        }
        Ok(Self { dir, root, digest })
    }
    pub fn record(&self) -> &Record {
        &self.root.record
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
#[derive(Clone, Serialize, Deserialize)]
struct Series {
    #[serde(with = "wire::buffer")]
    key: Vec<u8>,
    order: Order,
    last: Last,
    boundary: Option<Point>,
    points: Vec<Point>,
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
#[derive(Default)]
struct RowFrames(Vec<Series>, usize);
impl RowFrames {
    fn push(&mut self, out: &mut impl Write, row: Series, max: usize) -> Result<()> {
        let pts: usize = row.points.iter().map(|p| 32 + p.detail.len()).sum();
        self.1 += row.key.len() + pts;
        self.0.push(row);
        if self.0.len() >= max || self.1 >= 1 << 20 {
            self.flush(out)?;
        }
        Ok(())
    }
    fn flush(&mut self, out: &mut impl Write) -> Result<()> {
        if !self.0.is_empty() {
            write_frame(out, &Frame::Rows(mem::take(&mut self.0)))?;
            self.1 = 0;
        }
        Ok(())
    }
}
struct WindowFrames(String, i64, bool, Vec<Column>, usize);
impl WindowFrames {
    fn begin(out: &mut impl Write, tier: &str, end: i64, remote: bool) -> Result<Self> {
        let mut f = Self(tier.into(), end, remote, Vec::new(), 0);
        f.emit(out)?;
        Ok(f)
    }
    fn emit(&mut self, out: &mut impl Write) -> Result<()> {
        self.4 = 0;
        let fr = Frame::Window {
            tier: self.0.clone(),
            end: self.1,
            remote: self.2,
            columns: mem::take(&mut self.3),
        };
        write_frame(out, &fr)
    }
    fn push(&mut self, out: &mut impl Write, col: Column) -> Result<()> {
        self.4 += col.key.len() + col.data.len();
        self.3.push(col);
        if self.4 >= 1 << 20 {
            self.emit(out)?;
        }
        Ok(())
    }
    fn finish(mut self, out: &mut impl Write) -> Result<()> {
        if !self.3.is_empty() {
            self.emit(out)?;
        }
        Ok(())
    }
}
fn write_frame(out: &mut impl Write, frame: &Frame) -> Result<()> {
    let plain = wire::encode(frame)?;
    ensure!(plain.len() <= MAX_FRAME, "oversized tenant backup frame");
    let packed = lz4_flex::block::compress_prepend_size(&plain);
    out.write_all(&u32::try_from(packed.len())?.to_le_bytes())?;
    Ok(out.write_all(&packed)?)
}
fn read_frame(input: &mut impl Read) -> Result<Frame> {
    let mut len = [0; 4];
    input.read_exact(&mut len)?;
    let size = u32::from_le_bytes(len) as usize;
    let ok = (4..=MAX_FRAME + (2 << 20)).contains(&size);
    ensure!(ok, "bad tenant frame size");
    let mut data = vec![0; size];
    input.read_exact(&mut data)?;
    let ok = u32::from_le_bytes(data[..4].try_into()?) as usize <= MAX_FRAME;
    ensure!(ok, "oversized frame");
    wire::decode(&lz4_flex::block::decompress_size_prepended(&data)?)
}
fn read_header(input: &mut impl Read) -> Result<Header> {
    let Frame::Start(h) = read_frame(input)? else {
        bail!("missing backup header")
    };
    Ok(h)
}
fn check_end(input: &mut impl BufRead) -> Result<()> {
    ensure!(input.fill_buf()?.is_empty(), "trailing backup data");
    Ok(())
}

pub struct Pause(Database);
impl Drop for Pause {
    fn drop(&mut self) {
        self.0.inner.core.exporting.store(false, Ordering::Release);
    }
}
impl Database {
    pub fn pause_for_export(&self) -> Result<Pause> {
        let c = &self.inner.core;
        let _bar = c.ordered.lock();
        let busy = c.exporting.swap(true, Ordering::AcqRel);
        ensure!(!busy, "export in progress");
        Ok(Pause(self.clone()))
    }
    pub fn export_snapshot(&self, at: i64, valid: impl Fn() -> bool) -> Result<Snapshot> {
        while !crate::storage::rollup::prepare_backup(&self.inner.core, at)? {
            ensure!(valid(), "tenant export expired");
        }
        Ok(self.snapshot())
    }
}
impl Snapshot {
    pub fn export_tenant(
        &self,
        f: File,
        ord: Option<&RwLock<Orders>>,
        ok: impl Fn() -> bool,
    ) -> Result<()> {
        self.stream_tenant(BufWriter::new(&f), ord, &ok)?;
        f.sync_all()?;
        ensure!(ok(), "expired tenant export");
        Ok(())
    }
    pub fn stream_tenant(
        &self,
        mut out: impl Write,
        orders: Option<&RwLock<Orders>>,
        valid: impl Fn() -> bool,
    ) -> Result<()> {
        let ok = (self.core.replicated || self.pending_min() == i64::MAX) && valid();
        ensure!(ok, "unsealed backup");
        let (cfg, series) = (self.config(), u32::try_from(self.series_count())?);
        let identity = cfg.identity.clone().context("unbound tenant")?;
        let (last, raw) = {
            let m = self.core.manifest.lock();
            let raw: Vec<_> = m.book.raw.values().map(|v| v.object.clone()).collect();
            (m.load_latest(&cfg.data_dir, series as usize)?, raw)
        };
        for r in raw {
            ensure!(valid(), "expired tenant export");
            let b = cfg.archive.as_ref().context("missing raw binding")?;
            b.wait(b.verify(&r))
                .context("raw verification unavailable")?;
        }
        let hdr = Header {
            identity: identity.clone(),
            replicated: self.core.replicated,
            policy: cfg.policy_version,
            metadata: (*self.metadata()).clone(),
            retained: self.state.retained_from,
            sealed: self.core.sealed_before.load(Ordering::Acquire),
            series,
        };
        write_frame(&mut out, &Frame::Start(hdr))?;
        let (mut buf, mut rf) = (Buffers::default(), RowFrames::default());
        for start in (0..series).step_by(128) {
            ensure!(valid(), "expired tenant export");
            let ids: Vec<_> = (start..(start + 128).min(series)).collect();
            let mut bnd = vec![vec![]; ids.len()];
            if let Some(p) = &self.state.boundary {
                p.collect(&ids, i64::MIN, i64::MAX, &mut bnd, &mut buf)?;
            }
            let raw = self.raw_with(&ids, i64::MIN, i64::MAX, &mut buf)?;
            for ((id, points), mut pfx) in ids.into_iter().zip(raw).zip(bnd) {
                ensure!(pfx.len() <= 1, "duplicate boundary");
                let last_s = points.last().map(|p| Last::from_sample(p.as_ref()));
                let last_s = last_s.unwrap_or_else(|| last.get_persisted(id));
                let row = Series {
                    key: self.core.catalog.read().key(id).to_vec(),
                    order: format::order_for(orders, id)?,
                    last: last_s,
                    boundary: pfx.pop(),
                    points,
                };
                rf.push(&mut out, row, usize::MAX)?;
            }
            rf.flush(&mut out)?;
        }
        for (tier, windows) in self.state.rollups.iter() {
            let mut prev = None;
            for (&end, w) in windows {
                ensure!(valid(), "expired tenant export");
                let cold = !self.core.replicated && w.remote.is_some();
                let mut fr = WindowFrames::begin(&mut out, tier, end, cold)?;
                let mut push = |mut c: Column| -> Result<()> {
                    let ord_ok = c.id < series && c.order == format::order_for(orders, c.id)?;
                    let ok = ord_ok && self.core.catalog.read().key_equals(c.id, &c.key) && valid();
                    ensure!(ok, "archive dictionary mismatch");
                    let name = model::label(&c.key, model::NAME);
                    c.kind = self
                        .state
                        .metadata
                        .get(name)
                        .map_or_else(Default::default, |m| m.kind);
                    fr.push(&mut out, c)
                };
                if let Some(r) = &w.remote {
                    r.validate(&identity)?;
                    if prev.as_ref().is_none_or(|(d, _, _)| d != &r.digest) {
                        let b = cfg.archive.as_ref().context("missing source binding")?;
                        let data = b.wait(b.inspect(r)).context("backup source unavailable")?;
                        prev = Some((r.digest, format::verify(r, &data)?, data));
                    }
                    let (_, idx, data) = prev.as_ref().unwrap();
                    format::scan_cols(idx, data, |e| e == end, |_, c| push(c))?;
                } else {
                    format::iter_win_cols(self, w, orders, |c| {
                        let (key, data) = (c.key.to_vec(), c.data.to_vec());
                        push(Column {
                            id: c.id,
                            key,
                            kind: c.kind,
                            order: c.order,
                            data,
                        })
                    })?;
                }
                fr.finish(&mut out)?;
            }
        }
        write_frame(&mut out, &Frame::End)?;
        out.flush()?;
        ensure!(valid(), "expired tenant export");
        Ok(())
    }
}

fn col_hash(key: &[u8], order: Order) -> Result<Hash> {
    Ok(wire::sha256(&wire::encode(&(key, order))?))
}
fn keep_part(dst: &Path, p: segment::Part) -> Result<Option<segment::Part>> {
    if p.count > 0 {
        Ok(Some(p))
    } else {
        fs::remove_file(dst.join(p.file))?;
        Ok(None)
    }
}
pub struct Plan {
    stage: Stage,
    pub parts: Vec<Piece>,
    pub metadata: Meta,
}
impl Plan {
    pub fn path(&self, shard: u32) -> PathBuf {
        Bundle::part(self.stage.path(), shard)
    }
}
struct Source(BufReader<File>, Vec<(u32, u32, Hash)>, Frame);
impl Source {
    fn key(&self) -> Option<(&str, i64)> {
        match &self.2 {
            Frame::Window { tier, end, .. } => Some((tier, *end)),
            _ => None,
        }
    }
}
struct Target(Config, BufWriter<File>, u32, u64, u64);
impl Target {
    fn window(
        &mut self,
        name: &str,
        end: i64,
        rem: bool,
        mut cols: Vec<Column>,
        root: Hash,
        repl: bool,
    ) -> Result<()> {
        let tier = self.0.tiers.iter().find(|t| t.name == name);
        let tier = tier.context("unknown restore tier")?;
        let step = ms(tier.interval);
        let ok = end.rem_euclid(step) == 0 && (!rem || tier.storage.remote());
        ensure!(ok, "wrong tier storage");
        cols.sort_unstable_by_key(|c| c.id);
        let ok = cols.windows(2).all(|p| p[0].id < p[1].id);
        ensure!(ok, "duplicate contribution");
        if rem && !repl {
            let b = self.0.archive.as_ref().context("missing target binding")?;
            self.3 += 1;
            let mut h = ObjHeader::for_binding(b, 3, name, self.3, step, (end, end), repl);
            h.policy = self.0.policy_version;
            h.upload =
                wire::sha256(&wire::encode(&(root, &b.scope, name, end))?)[..16].try_into()?;
            let mut bld = format::Builder::new(h, b.pool.limits.archive_block_kib << 10)?;
            for c in cols {
                bld.add(end, c)?;
            }
            let (r, bytes) = bld.finish()?;
            self.4 = self.4.checked_add(r.size).context("capacity exceeded")?;
            let q = &self.0.quotas;
            let ok = q.remote_bytes.is_none_or(|n| n >= self.4)
                && q.temporary_bytes.is_none_or(|n| n >= r.size);
            ensure!(ok, "target archive quota exceeded");
            b.wait(b.install(&r, bytes.into()))
                .map_err(|_| anyhow::anyhow!("target object failed"))?;
            write_frame(&mut self.1, &Frame::Object(Box::new(r)))
        } else {
            let mut fr = WindowFrames::begin(&mut self.1, name, end, false)?;
            for c in cols {
                fr.push(&mut self.1, c)?;
            }
            fr.finish(&mut self.1)
        }
    }
}
impl Bundle {
    pub fn plan(
        &self,
        target: &Record,
        base: &Config,
        count: u32,
        repl: bool,
        pool: &Arc<Pool>,
        valid: impl Fn() -> bool,
    ) -> Result<Plan> {
        let src = &self.root.record;
        let ok = src.id() != target.id()
            && count.is_power_of_two()
            && (self.root.replicated == repl || target.tenant.policy.tiers.is_empty())
            && target.tenant.policy == src.tenant.policy
            && target.tenant.ha == src.tenant.ha;
        ensure!(ok, "restore requires fresh tenant and matching policy/HA");
        let parent = self.dir.parent().context("missing backup dir")?;
        let stage = Stage::begin(parent, target.id())?;
        let (mut outputs, mut sources) = (Vec::new(), Vec::new());
        let (mut meta, mut retained, mut sealed, mut total) = (None, i64::MIN, i64::MIN, 0u64);
        for i in 0..self.root.shards.len() {
            let mut file = BufReader::new(File::open(Self::part(&self.dir, i as u32))?);
            let h = read_header(&mut file)?;
            self.root.check(&h, i as u32)?;
            let same = meta.get_or_insert_with(|| h.metadata.clone()) == &h.metadata;
            ensure!(same, "inconsistent metadata");
            (retained, sealed) = (retained.max(h.retained), sealed.max(h.sealed));
            total = total
                .checked_add(u64::from(h.series))
                .context("series overflow")?;
            sources.push((file, h.series));
        }
        let ok = target
            .tenant
            .quotas
            .registered_series
            .is_none_or(|n| total <= n);
        ensure!(ok, "target series quota exceeded");
        let metadata = meta.context("missing shards")?;
        let big = repl && wire::serialized_size(&metadata)? > (4 * 1024 * 1024 - 4096) as u64;
        ensure!(!big, crate::storage::WriteError::MetadataTooLarge);
        for shard in 0..count {
            let mut cfg = target.engine(base, shard, count);
            if repl {
                (cfg.series_reservation, cfg.quotas.new_series_per_second) = (None, None);
            }
            pool.attach(&mut cfg, target)?;
            let mut file = BufWriter::new(File::create_new(Self::part(stage.path(), shard))?);
            let identity = cfg.identity.clone().context("missing target identity")?;
            let hdr = Header {
                identity,
                replicated: repl,
                policy: cfg.policy_version,
                metadata: metadata.clone(),
                retained,
                sealed,
                series: 0,
            };
            write_frame(&mut file, &Frame::Start(hdr))?;
            outputs.push(Target(cfg, file, 0, 0, 0));
        }
        let sh = |r: &Record, k: &[u8], n, sc: &mut Vec<u8>| {
            routing::group_shard(r.id(), k, n, sc, r.tenant.ha.as_ref())
        };
        let (mut cursors, mut sc, src_n) = (Vec::new(), Vec::new(), self.root.shards.len() as u32);
        for (idx, (mut file, n)) in sources.into_iter().enumerate() {
            let mut remap = Vec::new();
            let next = loop {
                ensure!(valid(), "restore expired");
                let frame = read_frame(&mut file)?;
                let Frame::Rows(rows) = frame else {
                    break frame;
                };
                let mut batches = BTreeMap::<u32, Vec<Series>>::new();
                for row in rows {
                    model::check_key(&row.key)?;
                    let ok = sh(src, &row.key, src_n, &mut sc) == idx as u32;
                    ensure!(ok, "misrouted series");
                    let dst = sh(target, &row.key, count, &mut sc);
                    let out = &mut outputs[dst as usize];
                    remap.push((dst, out.2, col_hash(&row.key, row.order)?));
                    out.2 += 1;
                    let lim = out
                        .0
                        .series_reservation
                        .unwrap_or(out.0.max_series)
                        .min(out.0.max_series);
                    ensure!(out.2 as usize <= lim, "target series quota exceeded");
                    batches.entry(dst).or_default().push(row);
                }
                for (dst, rows) in batches {
                    write_frame(&mut outputs[dst as usize].1, &Frame::Rows(rows))?;
                }
            };
            ensure!(remap.len() == n as usize, "missing source series");
            cursors.push(Source(file, remap, next));
        }
        while let Some((t, end)) = cursors.iter().filter_map(Source::key).min() {
            let (tier, mut remote) = (t.to_owned(), false);
            let mut groups = BTreeMap::<u32, Vec<Column>>::new();
            for c in &mut cursors {
                while c.key() == Some((&tier, end)) {
                    ensure!(valid(), "restore expired");
                    let nxt = read_frame(&mut c.0)?;
                    let Frame::Window {
                        columns,
                        remote: cold,
                        ..
                    } = mem::replace(&mut c.2, nxt)
                    else {
                        unreachable!()
                    };
                    remote |= cold;
                    for mut col in columns {
                        let &(dst, id, hash) =
                            c.1.get(col.id as usize).context("unknown series")?;
                        ensure!(col_hash(&col.key, col.order)? == hash, "wrong contribution");
                        col.id = id;
                        groups.entry(dst).or_default().push(col);
                    }
                }
            }
            for (dst, out) in outputs.iter_mut().enumerate() {
                let cols = groups.remove(&(dst as u32)).unwrap_or_default();
                out.window(&tier, end, remote, cols, self.digest, repl)?;
            }
        }
        for (idx, mut c) in cursors.into_iter().enumerate() {
            ensure!(matches!(c.2, Frame::End), "invalid backup frames");
            check_end(&mut c.0)?;
            self.root.shards[idx].verify(&Self::part(&self.dir, idx as u32))?;
        }
        let mut parts = Vec::new();
        for (dst, mut out) in outputs.into_iter().enumerate() {
            write_frame(&mut out.1, &Frame::End)?;
            out.1.flush()?;
            out.1.get_ref().sync_all()?;
            let part = Piece::inspect(&Self::part(stage.path(), dst as u32))?;
            let ok = out.0.quotas.temporary_bytes.is_none_or(|n| n >= part.size);
            ensure!(ok, "staging quota exceeded");
            parts.push(part);
        }
        Ok(Plan {
            stage,
            parts,
            metadata,
        })
    }
}

pub struct Installed {
    pub orders: Orders,
    pub sealed: i64,
}
pub fn install(
    src: &Path,
    p: &Piece,
    cfg: &Config,
    dst: &Path,
    repl: bool,
    idx: bool,
) -> Result<Installed> {
    install_scoped(src, p, cfg, dst, repl, idx, None)
}
pub fn install_scoped(
    source: &Path,
    piece: &Piece,
    cfg: &Config,
    dst: &Path,
    repl: bool,
    indexed: bool,
    relocate: Option<(&str, Meta)>,
) -> Result<Installed> {
    piece.verify(source)?;
    let mut input = BufReader::new(File::open(source)?);
    let mut h = read_header(&mut input)?;
    if let Some((cluster, metadata)) = relocate {
        ensure!(h.identity.cluster == cluster, "wrong backup cluster");
        let cid = &cfg.identity.as_ref().context("unbound target")?.cluster;
        (h.identity.cluster, h.metadata) = (cid.clone(), metadata);
    }
    let ok = cfg.identity.as_ref() == Some(&h.identity)
        && h.replicated == repl
        && h.policy == cfg.policy_version;
    ensure!(ok, "target restore identity mismatch");
    let mut m = Manifest::default();
    (m.identity, m.book.sealed_before) = (Some(h.identity.clone()), h.sealed);
    m.retained_from = (h.retained != i64::MIN).then_some(h.retained);
    let mut defs = Journal::new_bound(dst, "series.log", journal::SERIES, Some(&h.identity))?;
    let (mut bytes, mut orders, mut latest) =
        (Vec::new(), Orders::default(), LatestSummary::default());
    let (mut next, mut raw, mut sc) = (None, None, Vec::new());
    let sh = |k: &[u8], sc: &mut _| {
        let (tid, ha) = (h.identity.tenant, cfg.cluster_ha.as_ref());
        routing::group_shard(tid, k, cfg.shards, sc, ha)
    };
    let prefix = segment::generate(dst, "prefix-0.zms".into(), 0, |bnd| {
        raw = Some(segment::generate(dst, "retained-0.zms".into(), 0, |bld| {
            loop {
                let frame = read_frame(&mut input)?;
                let Frame::Rows(rows) = frame else {
                    next = Some(frame);
                    break;
                };
                for row in rows {
                    let id = u32::try_from(orders.len())?;
                    model::check_key(&row.key)?;
                    let ok = sh(&row.key, &mut sc) == h.identity.shard;
                    ensure!(ok, "wrong target shard");
                    orders.push(row.order);
                    latest.record(id, row.last);
                    dictionary::define(&mut bytes, &row.key);
                    if bytes.len() >= 1 << 20 {
                        dictionary::append(&mut defs, &bytes, indexed)?;
                        bytes.clear();
                    }
                    if let Some(pt) = row.boundary {
                        bnd.add(id, &[pt.as_ref()])?;
                    }
                    if !row.points.is_empty() {
                        let mono = row.points.windows(2).all(|p| p[0].ts < p[1].ts)
                            && row.points.last().is_some_and(|p| p.ts == row.last.ts);
                        ensure!(mono, "invalid chronology");
                        let refs: Vec<_> = row.points.iter().map(Point::as_ref).collect();
                        bld.add(id, &refs)?;
                    }
                }
            }
            Ok(())
        })?);
        Ok(())
    })?;
    for (name, meta) in &h.metadata {
        dictionary::metadata(&mut bytes, name, meta)?;
    }
    if !bytes.is_empty() {
        dictionary::append(&mut defs, &bytes, indexed)?;
    }
    defs.sync()?;
    (m.through, m.series) = (1, orders.len());
    latest.resize(orders.len());
    checkpoint::write_latest(dst, 1, &latest)?;
    m.boundary = keep_part(dst, prefix)?;
    let raw = raw.context("missing raw segment")?;
    (m.count, m.parts) = (raw.count, keep_part(dst, raw)?.into_iter().collect());
    for t in &cfg.tiers {
        m.tiers.insert(
            t.name.clone(),
            StoredTier {
                policy: t.clone(),
                windows: Default::default(),
                sources: Default::default(),
                remote: Default::default(),
            },
        );
    }
    let mut part = 0u64;
    loop {
        let fr = next
            .take()
            .map(Ok)
            .unwrap_or_else(|| read_frame(&mut input))?;
        match fr {
            Frame::End => break,
            Frame::Window {
                tier,
                end,
                remote,
                columns,
            } => {
                let t = m.tiers.get_mut(&tier).context("unknown local tier")?;
                let ok = !remote || (repl && t.policy.storage.remote());
                ensure!(ok, "unexpected remote data");
                let files = t.windows.entry(end).or_default();
                if !columns.is_empty() {
                    part += 1;
                    let name = format!("tier-0-{part:x}.zms");
                    files.push(segment::generate(dst, name, 0, |out| {
                        for col in columns {
                            let ok = orders.get(col.id as usize) == Some(col.order);
                            ensure!(ok, "unknown column");
                            let pts = format::decode_col(&col.data)?;
                            let refs: Vec<_> = pts.iter().map(Point::as_ref).collect();
                            out.add(col.id, &refs)?;
                        }
                        Ok(())
                    })?);
                }
            }
            Frame::Object(r) => {
                r.validate(&h.identity)?;
                let end = r.header.last;
                let t = m
                    .tiers
                    .get_mut(&r.header.tier)
                    .context("unknown object tier")?;
                let ok = r.header.first == end
                    && r.header.contributions == repl
                    && r.header.policy == cfg.policy_version
                    && t.policy.storage.remote()
                    && t.windows.insert(end, vec![]).is_none();
                ensure!(ok, "conflicting restored archive");
                m.book.record_loc(&r);
                m.book.generation = m.book.generation.max(r.header.generation);
                m.book.sealed_before = m.book.sealed_before.max(end);
                t.sources.insert(end, r.digest);
                t.remote.insert(end, *r);
            }
            _ => bail!("unexpected restore frame"),
        }
    }
    check_end(&mut input)?;
    for t in m.tiers.values_mut().filter(|t| t.policy.storage.remote()) {
        for (&end, files) in t.windows.iter().filter(|(e, _)| !t.remote.contains_key(e)) {
            t.sources.insert(end, super::source_hash(dst, files)?);
        }
    }
    m.publish(dst)?;
    if let Some(lim) = cfg.quotas.local_bytes {
        let usage = fs::read_dir(dst)?
            .map(|f| Ok(f?.metadata()?.len()))
            .sum::<std::io::Result<u64>>()?;
        ensure!(usage <= lim, "target disk quota exceeded");
    }
    Ok(Installed {
        orders,
        sealed: m.book.sealed_before,
    })
}

struct Carry(Vec<Vec<(Regex, Option<MetricKind>)>>, Meta);
impl Carry {
    fn new(tiers: &[Tier], metadata: Meta) -> Result<Self> {
        let ts = tiers
            .iter()
            .map(|t| {
                t.rules
                    .iter()
                    .map(|r| Ok((Regex::new(&format!("^(?:{})$", r.metric))?, r.kind)))
                    .collect()
            })
            .collect::<Result<_>>()?;
        Ok(Self(ts, metadata))
    }
    fn non_delta(&self, key: &[u8], pt: &Point) -> bool {
        if self.0.is_empty() {
            return false;
        }
        pt.as_ref().histogram().is_some() || {
            let name = model::label(key, model::NAME);
            let meta = self.1.get(name).map(|m| m.kind);
            self.0.iter().any(|rs| {
                let k = rs
                    .iter()
                    .find(|(re, _)| re.is_match(name))
                    .and_then(|(_, k)| *k);
                matches!(
                    k.or(meta).unwrap_or_default(),
                    MetricKind::Counter | MetricKind::Histogram | MetricKind::GaugeHistogram
                )
            })
        }
    }
}
fn merge_series(
    mut rows: Vec<Series>,
    retained: i64,
    carry: impl Fn(&[u8], &Point) -> bool,
) -> Result<Series> {
    let mut row = rows.pop().context("missing replica row")?;
    let mut anchors: Vec<_> = row.boundary.take().into_iter().collect();
    for o in rows {
        row.order = row.order.min(o.order);
        if o.last.end_ns() > row.last.end_ns() {
            row.last = o.last;
        }
        anchors.extend(o.boundary);
        row.points.extend(o.points);
    }
    (row.points, row.boundary) = history(row.points, anchors)?;
    let mut split = row.points.partition_point(|p| p.ts < retained);
    if split > 0 {
        if row.points[0].as_ref().is_delta() {
            if let Some(p) = row.boundary.take() {
                row.points.insert(0, p);
                split += 1;
            }
            crate::delta::fold_prefix(&mut row.points[..split])?;
            row.boundary = row.points.drain(..split).next_back();
        } else if let Some(last) = row.points.drain(..split).next_back()
            && carry(&row.key, &last)
        {
            let mut cands: Vec<_> = row.boundary.take().into_iter().collect();
            cands.push(last);
            row.boundary = crate::history::points(cands)?.pop();
        }
    }
    if let Some(last) = row.points.last() {
        row.last = Last::from_sample(last.as_ref());
    }
    Ok(row)
}
fn resolve_row(vers: Vec<(usize, Series)>, ret: i64, thr: &mut [i64], c: &Carry) -> Result<Series> {
    let Some((_, first)) = vers.first() else {
        bail!("missing row")
    };
    let diff = vers.len() != thr.len()
        || vers
            .iter()
            .skip(1)
            .any(|(_, r)| r.points != first.points || r.boundary != first.boundary);
    let (mut inputs, check) = (Vec::new(), |k: &[u8], p: &Point| c.non_delta(k, p));
    if !thr.is_empty() && diff {
        inputs.resize(thr.len(), None);
        for (src, row) in &vers {
            let norm = merge_series(vec![row.clone()], ret, check)?;
            inputs[*src] = Some((norm.points, norm.boundary));
        }
    }
    let rows = vers.into_iter().map(|(_, r)| r).collect();
    let merged = merge_series(rows, ret, check)?;
    for (until, src) in thr.iter_mut().zip(inputs) {
        let (pts, bnd) = src.unwrap_or_default();
        if bnd != merged.boundary {
            *until = (*until).min(ret);
            continue;
        }
        let it = pts.iter().zip(&merged.points);
        let n = it.take_while(|(a, b)| a == b).count();
        for p in pts.get(n).into_iter().chain(merged.points.get(n)) {
            *until = (*until).min(p.ts);
        }
    }
    Ok(merged)
}
pub fn merge(paths: &[PathBuf], dest: &Path, tiers: &[Tier]) -> Result<Piece> {
    let src = paths.first().context("empty replica set")?;
    let first = Piece::inspect(src)?;
    if paths.iter().skip(1).all(|p| first.verify(p).is_ok()) {
        let mut w = File::create_new(dest)?;
        std::io::copy(&mut File::open(src)?, &mut w)?;
        w.sync_all()?;
        return Ok(first);
    }
    let scratch = TempDir::new_in(dest.parent().context("missing output dir")?)?;
    let db = Redb::builder()
        .set_cache_size(32 << 20)
        .create(scratch.path().join("merge.redb"))?;
    let mut tx = db.begin_write()?;
    tx.set_durability(Durability::None)?;
    let (mut rows, mut windows) = (tx.open_table(ROWS)?, tx.open_table(WINDOWS)?);
    let mut header: Option<Header> = None;
    for (source, path) in paths.iter().enumerate() {
        let mut inp = BufReader::new(File::open(path)?);
        let h = read_header(&mut inp)?;
        ensure!(h.replicated, "expected replica export");
        if let Some(p) = &mut header {
            let ok = p.identity == h.identity && p.policy == h.policy && p.metadata == h.metadata;
            ensure!(ok, "incompatible replica export");
            (p.retained, p.sealed) = (p.retained.max(h.retained), p.sealed.max(h.sealed));
        } else {
            header = Some(h);
        }
        loop {
            match read_frame(&mut inp)? {
                Frame::Rows(b) => {
                    for r in b {
                        let k = r.key.clone();
                        rpush!(rows, k.as_slice(), (source, r));
                    }
                }
                Frame::Window {
                    tier,
                    end,
                    remote,
                    columns,
                } => {
                    let mk = (tier.as_str(), end, &[][..]);
                    let (was, mut pres): (bool, Vec<usize>) =
                        rget!(windows, mk).unwrap_or_default();
                    if pres.last() != Some(&source) {
                        pres.push(source);
                        rput!(windows, mk, (remote || was, pres));
                    }
                    for c in columns {
                        let k = c.key.clone();
                        rpush!(windows, (tier.as_str(), end, k.as_slice()), (source, c));
                    }
                }
                Frame::End => break,
                _ => bail!("logical merge requires self-contained exports"),
            }
        }
        check_end(&mut inp)?;
    }
    let mut h = header.context("missing header")?;
    h.series = u32::try_from(rows.len()?)?;
    let (retained, carry) = (h.retained, Carry::new(tiers, h.metadata.clone())?);
    let mut out = BufWriter::new(File::create_new(dest)?);
    write_frame(&mut out, &Frame::Start(h))?;
    let (mut ids, mut rf) = (tx.open_table(IDS)?, RowFrames::default());
    let mut through = if tiers.is_empty() {
        vec![]
    } else {
        vec![i64::MAX; paths.len()]
    };
    for (idx, item) in rows.iter()?.enumerate() {
        let (k, v) = item?;
        let row = resolve_row(wire::decode(v.value())?, retained, &mut through, &carry)?;
        rput!(ids, k.value(), (idx as u32, row.order));
        rf.push(&mut out, row, 128)?;
    }
    rf.flush(&mut out)?;
    let mut grp: Option<(WindowFrames, bool)> = None;
    for item in windows.iter()? {
        let (k, v) = item?;
        let (tier, end, key) = k.value();
        if key.is_empty() {
            if let Some((prev, _)) = grp.take() {
                prev.finish(&mut out)?;
            }
            let t = tiers
                .iter()
                .find(|p| p.name == tier)
                .context("unknown tier")?;
            let hist = end.saturating_sub(ms(t.interval)) < retained;
            let (remote, pres): (bool, Vec<usize>) = wire::decode(v.value())?;
            if hist || pres.iter().any(|&s| through[s] >= end) {
                grp = Some((WindowFrames::begin(&mut out, tier, end, remote)?, hist));
            }
            continue;
        }
        let Some((g, hist)) = grp.as_mut() else {
            continue;
        };
        ensure!(g.0 == tier && g.1 == end, "wrong window group");
        let raw: Vec<(usize, Column)> = wire::decode(v.value())?;
        let keep = |(s, c)| (*hist || through[s] >= end).then_some(c);
        let mut cols: Vec<_> = raw.into_iter().filter_map(keep).collect();
        let Some(mut col) = cols.pop() else { continue };
        for o in cols {
            if col.data != o.data {
                let eq = format::decode_col(&col.data)? == format::decode_col(&o.data)?;
                ensure!(eq, "conflicting sealed rollup");
            }
        }
        (col.id, col.order) = rget!(ids, key).context("missing remapped source")?;
        g.push(&mut out, col)?;
    }
    if let Some((g, _)) = grp {
        g.finish(&mut out)?;
    }
    write_frame(&mut out, &Frame::End)?;
    out.flush()?;
    out.get_ref().sync_all()?;
    Piece::inspect(dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        model::{Batch, NAME, SampleRef},
        storage::replica::{NoopWindows, Replica, Shared},
        tenant::{Ha, Platform, Tenant},
    };

    #[test]
    fn sweep_excludes_active_jobs_other_tenants_and_published_bundles() -> Result<()> {
        let root = tempfile::tempdir()?;
        let a: TenantId = "10".parse().unwrap();
        let b: TenantId = "101".parse().unwrap();
        let active = Stage::begin(root.path(), a)?;
        let stage = Stage::begin(root.path(), a)?;
        let foreign = Stage::begin(root.path(), b)?;
        let abandoned = stage.temp.keep();
        drop(stage._lease);
        let other = foreign.temp.keep();
        drop(foreign._lease);
        assert!(Bundle::retained(root.path(), a)?);
        let published = root.path().join("independent");
        fs::create_dir(&published)?;
        Stage::sweep(root.path(), a)?;
        assert!(active.path().exists() && other.exists() && published.exists());
        assert!(!abandoned.exists());
        drop(active);
        assert!(!Bundle::retained(root.path(), a)?);
        assert!(Bundle::retained(root.path(), b)?);
        Ok(())
    }

    #[test]
    fn multishard_ha_bundle_plan_and_install_reshards_cleanly() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let src_id: TenantId = "101".parse().unwrap();
        let dst_id: TenantId = "202".parse().unwrap();
        let ha = Ha::default();
        let make_record = |id: TenantId, name: &str| {
            let mut r = Record::new(
                Tenant {
                    ha: Some(ha.clone()),
                    id,
                    name: name.into(),
                    state: crate::tenant::State::Active,
                    placement_id: String::new(),
                    storage_binding: None,
                    storage_binding_version: None,
                    retention_hold: false,
                    quotas: Default::default(),
                    policy: Default::default(),
                },
                0,
            );
            r.tenant.policy.backfill_window = std::time::Duration::from_secs(7200);
            r
        };
        let src_record = make_record(src_id, "src");
        let dst_record = make_record(dst_id, "dst");
        let base = Config {
            cluster_id: "test-cluster".into(),
            platform: Platform::default(),
            ..Default::default()
        };

        let src_shards = 4u32;
        let pool = Pool::new(&base.platform, &base.cluster_id, dir.path());
        let shared = Shared::new(1, pool.clone(), Arc::new(NoopWindows));
        let backup_root = dir.path().join("backups");
        let stage = Stage::begin(&backup_root, src_id)?;

        let mut expected_series = std::collections::BTreeMap::<Vec<u8>, Vec<(i64, u64)>>::new();
        let mut per_shard: Vec<Batch> = (0..src_shards).map(|_| Batch::default()).collect();
        let mut scratch = Vec::new();
        for host in 0..24u32 {
            for replica in ["a", "b"] {
                let mut labels = [
                    (NAME, "http_requests_total"),
                    ("cluster", "prod"),
                    ("host", &format!("h{host}")),
                    ("__replica__", replica),
                ];
                let mut key_bytes = Vec::new();
                model::encode_key(&mut labels, &mut key_bytes)?;
                let shard =
                    routing::group_shard(src_id, &key_bytes, src_shards, &mut scratch, Some(&ha));
                let b = &mut per_shard[shard as usize];
                let k = b.canonical_key(&key_bytes)?;
                let ts = 10_000 + i64::from(host) * 100;
                let val = (host as f64) + if replica == "a" { 0.25 } else { 0.75 };
                b.push(k, SampleRef::float(ts, val))?;
                expected_series.insert(key_bytes, vec![(ts, val.to_bits())]);
            }
        }
        for shard in 0..src_shards {
            let mut cfg = src_record.engine(&base, shard, src_shards);
            cfg.cluster_ha = Some(ha.clone());
            let shard_dir = dir.path().join(format!("src-{shard}"));
            let mut rep = Replica::open(cfg, &shared, &shard_dir, true)?;
            if !per_shard[shard as usize].is_empty() {
                rep.commit(std::mem::take(&mut per_shard[shard as usize]), 20_000)?;
                rep.freeze().seal(0)?;
            }
            let file = File::create_new(Bundle::part(stage.path(), shard))?;
            rep.snapshot(20_000).export_tenant(file, None, || true)?;
        }

        let key = Bundle::finish(
            stage,
            base.cluster_id.clone(),
            src_record,
            20_000,
            src_shards,
            true,
        )?;
        let bundle = Bundle::open(&backup_root, &key, src_id)?;

        let dst_shards = 8u32;
        let plan = bundle.plan(&dst_record, &base, dst_shards, true, &pool, || true)?;
        let mut restored_series = std::collections::BTreeMap::<Vec<u8>, Vec<(i64, u64)>>::new();
        for shard in 0..dst_shards {
            let mut cfg = dst_record.engine(&base, shard, dst_shards);
            cfg.cluster_ha = Some(ha.clone());
            let dst_dir = dir.path().join(format!("dst-{shard}"));
            fs::create_dir_all(&dst_dir)?;
            install(
                &plan.path(shard),
                &plan.parts[shard as usize],
                &cfg,
                &dst_dir,
                true,
                true,
            )?;
            let rep = Replica::open(cfg, &shared, &dst_dir, true)?;
            let snap = rep.snapshot(20_000);
            let ids: Vec<u32> = (0..snap.series_count() as u32).collect();
            let keys = snap.keys(&ids);
            let rows = snap.raw(&ids, i64::MIN, i64::MAX)?;
            for (k, pts) in keys.into_iter().zip(rows) {
                restored_series.insert(k, pts.into_iter().map(|p| (p.ts, p.bits)).collect());
            }
            for entry in fs::read_dir(&dst_dir)? {
                let name = entry?.file_name();
                let s = name.to_string_lossy();
                if s.ends_with(".zms") {
                    assert!(!s.contains("restore"), "unexpected non-hex segment {s}");
                }
            }
        }
        assert_eq!(restored_series, expected_series);
        Ok(())
    }

    #[test]
    fn prop_bug36_bundle_plan_rejects_ha_mismatch() -> Result<()> {
        use std::time::Duration;
        use zm_core::prop;

        let dir = tempfile::tempdir()?;
        let base = Config {
            cluster_id: "test-cluster".into(),
            platform: Platform::default(),
            ..Default::default()
        };
        let pool = Pool::new(&base.platform, &base.cluster_id, dir.path());
        let shared = Shared::new(1, pool.clone(), Arc::new(NoopWindows));
        let make_rec = |id: TenantId, ha: Option<Ha>| {
            Record::new(
                Tenant {
                    ha,
                    id,
                    name: format!("t-{id}"),
                    state: crate::tenant::State::Active,
                    placement_id: String::new(),
                    storage_binding: None,
                    storage_binding_version: None,
                    retention_hold: false,
                    quotas: Default::default(),
                    policy: Default::default(),
                },
                0,
            )
        };
        let build_bundle = |sub: &str, tid: TenantId, ha: Option<Ha>| -> Result<Bundle> {
            let rec = make_rec(tid, ha.clone());
            let backup_root = dir.path().join(sub);
            let stage = Stage::begin(&backup_root, tid)?;
            let mut cfg = rec.engine(&base, 0, 1);
            cfg.cluster_ha = ha;
            let sdir = dir.path().join(format!("{sub}-shard"));
            let mut rep = Replica::open(cfg, &shared, &sdir, true)?;
            let mut b = Batch::default();
            let k = b.key(&mut [(NAME, "m"), ("cluster", "c1"), ("__replica__", "r1")])?;
            b.push(k, SampleRef::float(10_000, 1.0))?;
            rep.commit(b, 20_000)?;
            rep.freeze().seal(0)?;
            let file = File::create_new(Bundle::part(stage.path(), 0))?;
            rep.snapshot(20_000).export_tenant(file, None, || true)?;
            let key = Bundle::finish(stage, base.cluster_id.clone(), rec, 20_000, 1, true)?;
            Bundle::open(&backup_root, &key, tid)
        };
        let src_none = build_bundle("b-none", "101".parse().unwrap(), None)?;
        let src_ha = build_bundle("b-ha", "102".parse().unwrap(), Some(Ha::default()))?;
        let dst_id: TenantId = "202".parse().unwrap();

        prop::check(
            "bug36_bundle_plan_ha_mismatch",
            48,
            |r| {
                let use_ha = r.bool();
                let dst_kind = r.next_usize(5);
                let timeout = 10 + r.range_u64(0, 120);
                (use_ha, dst_kind, timeout)
            },
            |&(use_ha, dst_kind, timeout)| {
                prop::shrink_u64(timeout)
                    .into_iter()
                    .filter(|&t| t >= 10)
                    .map(move |t| (use_ha, dst_kind, t))
                    .collect()
            },
            |&(use_ha, dst_kind, timeout)| {
                let (bundle, src_ha) = if use_ha {
                    (&src_ha, Some(Ha::default()))
                } else {
                    (&src_none, None)
                };
                let dst_ha = match dst_kind {
                    0 => None,
                    1 => Some(Ha::default()),
                    2 => Some(Ha {
                        cluster_label: "alt_cluster".into(),
                        ..Ha::default()
                    }),
                    3 => Some(Ha {
                        replica_label: "alt_replica".into(),
                        ..Ha::default()
                    }),
                    _ => Some(Ha {
                        failover_timeout: Duration::from_secs(timeout),
                        ..Ha::default()
                    }),
                };
                let dst = make_rec(dst_id, dst_ha.clone());
                let res = bundle.plan(&dst, &base, 1, true, &pool, || true);
                if dst_ha == src_ha {
                    res.map_err(|e| format!("matching HA rejected: {e}"))?;
                } else if res.is_ok() {
                    return Err(format!(
                        "mismatched HA accepted: src={src_ha:?} dst={dst_ha:?}"
                    ));
                }
                Ok(())
            },
        );
        Ok(())
    }

    fn delta(start: u64, end: i64, value: f64) -> Point {
        let mut detail = vec![crate::model::DELTA];
        detail.extend_from_slice(&(start * 1_000_000 + 87).to_le_bytes());
        detail.extend_from_slice(&87u32.to_le_bytes());
        Point {
            ts: end,
            bits: value.to_bits(),
            detail: detail.into_boxed_slice(),
        }
    }

    #[test]
    fn tenant_cutoff_ahead_of_sparse_delta_copies_preserves_continuity() {
        let source = |boundary, points: Vec<Point>| Series {
            key: vec![1],
            order: Order::default(),
            last: Last::from_sample(points.last().unwrap().as_ref()),
            boundary,
            points,
        };
        let first = delta(1, 2, 1.);
        let second = delta(2, 3, 2.);
        let third = delta(3, 4, 4.);
        let before = source(None, vec![first.clone(), second.clone(), third.clone()]);
        let after = source(Some(first), vec![second, third.clone()]);
        let merged = merge_series(vec![before, after], 4, |_, _| false).unwrap();
        assert_eq!(merged.points, [third]);
        assert_eq!(merged.boundary, Some(delta(1, 3, 3.)));
        let incompatible = source(Some(delta(1, 3, 9.)), merged.points.clone());
        assert!(merge_series(vec![merged, incompatible], 4, |_, _| false).is_err());
    }

    #[test]
    fn prop_bug25_reconcile_preserves_counter_and_histogram_baselines() {
        use crate::config::{Rule, Tier};
        use crate::model::Metadata;
        use zm_core::prop;

        let float_pt = |ts: i64, v: f64| Point {
            ts,
            bits: v.to_bits(),
            detail: Box::new([]),
        };
        let hist_pt = |ts: i64, v: f64| {
            let mut detail = vec![0u8; 21];
            detail[0] = crate::model::HISTOGRAM;
            detail[13..21].copy_from_slice(&v.to_le_bytes());
            Point {
                ts,
                bits: 0,
                detail: detail.into_boxed_slice(),
            }
        };
        prop::check(
            "bug25_reconcile_baselines_and_retention_skew",
            96,
            |r| {
                // mode: 0=counter(meta), 1=counter(rule), 2=histogram(meta), 3=native_hist, 4=gauge(meta)
                let mode = r.next_usize(5);
                let retained = 10_000 + r.range_i64(0, 50_000);
                let n_exp = 1 + r.next_usize(4);
                let n_keep = 1 + r.next_usize(3);
                let mut exp = Vec::with_capacity(n_exp);
                let mut t = retained - 5000;
                for i in 0..n_exp {
                    t += 100 + r.range_i64(0, 500);
                    if t >= retained {
                        t = retained - (n_exp - i) as i64;
                    }
                    exp.push((t, (i + 1) as f64 * 10.0));
                }
                let mut keep = Vec::with_capacity(n_keep);
                let mut tk = retained;
                for i in 0..n_keep {
                    tk += 100 + r.range_i64(0, 500);
                    keep.push((tk, 100.0 + (i as f64) * 5.0));
                }
                (mode, retained, exp, keep)
            },
            |(mode, retained, exp, keep)| {
                let mut out = Vec::new();
                if exp.len() > 1 {
                    let mut e = exp.clone();
                    e.pop();
                    out.push((*mode, *retained, e, keep.clone()));
                }
                if keep.len() > 1 {
                    let mut k = keep.clone();
                    k.pop();
                    out.push((*mode, *retained, exp.clone(), k));
                }
                out
            },
            |(mode, retained, exp, keep)| -> Result<(), String> {
                let mut key = Vec::new();
                let name = match mode {
                    0 => "http_requests_total",
                    1 => "rule_counter",
                    2 => "req_latency_bucket",
                    3 => "native_hist",
                    _ => "cpu_temp_gauge",
                };
                model::encode_key(&mut [(model::NAME, name), ("host", "h1")], &mut key).unwrap();
                let mut meta = Meta::new();
                match mode {
                    0 => {
                        meta.insert(
                            name.into(),
                            Metadata {
                                kind: MetricKind::Counter,
                                ..Default::default()
                            },
                        );
                    }
                    2 => {
                        meta.insert(
                            name.into(),
                            Metadata {
                                kind: MetricKind::Histogram,
                                ..Default::default()
                            },
                        );
                    }
                    4 => {
                        meta.insert(
                            name.into(),
                            Metadata {
                                kind: MetricKind::Gauge,
                                ..Default::default()
                            },
                        );
                    }
                    _ => {}
                }
                let tier = Tier {
                    name: "t1".into(),
                    interval: std::time::Duration::from_secs(60),
                    retention: std::time::Duration::from_secs(3600),
                    storage: Default::default(),
                    rules: if *mode == 1 {
                        vec![Rule {
                            metric: "rule_counter".into(),
                            kind: Some(MetricKind::Counter),
                            stats: None,
                            group_by: None,
                        }]
                    } else {
                        vec![]
                    },
                };
                let carry = Carry::new(&[tier], meta).map_err(|e| e.to_string())?;
                let should_carry = *mode != 4;
                let mk_pt = |&(ts, v): &(i64, f64)| {
                    if *mode == 3 {
                        hist_pt(ts, v)
                    } else {
                        float_pt(ts, v)
                    }
                };
                let exp_pts: Vec<Point> = exp.iter().map(mk_pt).collect();
                let keep_pts: Vec<Point> = keep.iter().map(mk_pt).collect();
                let all_pts: Vec<Point> = exp_pts.iter().chain(&keep_pts).cloned().collect();
                let last = Last::from_sample(keep_pts.last().unwrap().as_ref());
                let mk_row = |boundary, points| Series {
                    key: key.clone(),
                    order: Order::default(),
                    last,
                    boundary,
                    points,
                };
                let expect_bnd = should_carry.then(|| exp_pts.last().unwrap().clone());
                let r0 = mk_row(expect_bnd.clone(), keep_pts.clone());
                let r1 = mk_row(None, all_pts);
                let mut through = vec![i64::MAX, i64::MAX];
                let merged = resolve_row(
                    vec![(0, r0.clone()), (1, r1.clone())],
                    *retained,
                    &mut through,
                    &carry,
                )
                .map_err(|e| e.to_string())?;
                if merged.points != keep_pts {
                    return Err("retained points mismatch".into());
                }
                if merged.boundary != expect_bnd {
                    return Err(format!(
                        "mode={mode} lost/spurious boundary: got {:?}, want {:?}",
                        merged.boundary, expect_bnd
                    ));
                }
                if through != [i64::MAX, i64::MAX] {
                    return Err(format!(
                        "mode={mode} falsely clamped healthy replica with older retained: {through:?}"
                    ));
                }
                if should_carry {
                    let r2 = mk_row(None, keep_pts);
                    let mut th3 = vec![i64::MAX; 3];
                    resolve_row(vec![(0, r0), (1, r1), (2, r2)], *retained, &mut th3, &carry)
                        .map_err(|e| e.to_string())?;
                    if th3[0] != i64::MAX || th3[1] != i64::MAX || th3[2] > *retained {
                        return Err(format!("divergent replica not clamped properly: {th3:?}"));
                    }
                }
                Ok(())
            },
        );
    }
}

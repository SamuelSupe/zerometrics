//! A disposable snapshot of the inverted index. The append-only dictionary
//! defines identity. Check both the image and the ordered key prefix before
//! applying a snapshot, then index any definitions newer than that prefix.
use super::{Catalog, Inverted, Postings, Values};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{io::Read, path::Path, sync::atomic::Ordering::Relaxed};

const MAGIC: &[u8; 8] = b"ZMPS0001";
const MAX_BYTES: usize = 128 << 20;
const MAX_PAIRS: usize = 1_000_000;

pub struct IndexImage {
    pub through: usize,
    pub bytes: Vec<u8>,
}

fn put_string(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn word(input: &mut &[u8]) -> Result<u32> {
    let mut word = [0; 4];
    input.read_exact(&mut word)?;
    Ok(u32::from_le_bytes(word))
}

fn text<'a>(input: &mut &'a [u8]) -> Result<&'a str> {
    let mut word = [0; 2];
    input.read_exact(&mut word)?;
    let n = u16::from_le_bytes(word) as usize;
    ensure!(n > 0 && n <= input.len(), "invalid index string");
    let (s, tail) = input.split_at(n);
    *input = tail;
    Ok(std::str::from_utf8(s)?)
}

impl IndexImage {
    pub fn open(path: &Path) -> Option<Self> {
        let read = || -> Result<Self> {
            let file = std::fs::File::open(path)?;
            let size = usize::try_from(file.metadata()?.len())?;
            ensure!((24..=MAX_BYTES).contains(&size), "invalid index length");
            let mut bytes = vec![0; size];
            (&file).read_exact(&mut bytes)?;
            ensure!(&bytes[..8] == MAGIC, "unknown index version");
            let (data, mut footer) = bytes.split_at(size - 4);
            ensure!(
                crc32fast::hash(data) == word(&mut footer)?,
                "index checksum mismatch"
            );
            let through = word(&mut &data[8..])? as usize;
            ensure!(through > 0, "empty index prefix");
            Ok(Self { through, bytes })
        };
        if !path.exists() {
            return None;
        }
        read()
            .map_err(|e| tracing::warn!(%e,"will rebuild inverted index"))
            .ok()
    }

    pub(super) fn decode_prefix(self, keys: &super::Keys, prefix_crc: u32) -> Result<Inverted> {
        ensure!(self.through <= keys.len(), "wrong index prefix length");
        let mut input = &self.bytes[12..self.bytes.len() - 4];
        ensure!(word(&mut input)? == prefix_crc, "dictionary prefix differs");
        let mut raw_groups: Vec<(&str, Vec<(&str, Postings)>)> = Vec::new();
        let mut pairs = 0usize;
        for _ in 0..word(&mut input)? {
            let name = text(&mut input)?;
            let n = word(&mut input)? as usize;
            pairs = pairs.saturating_add(n);
            ensure!(
                n > 0 && pairs <= MAX_PAIRS && n <= input.len() / 11,
                "invalid posting list count"
            );
            let mut entries = Vec::with_capacity(n);
            for _ in 0..n {
                let label = text(&mut input)?;
                let len = word(&mut input)? as usize;
                ensure!((1..=self.through).contains(&len), "invalid posting length");
                let posting = if len == 1 {
                    let id = word(&mut input)?;
                    ensure!((id as usize) < self.through, "invalid singleton posting");
                    Postings::One(id)
                } else if len <= super::SMALL_IDS {
                    let mut ids = Vec::with_capacity(len);
                    for _ in 0..len {
                        let id = word(&mut input)?;
                        ensure!(
                            (id as usize) < self.through && ids.last().is_none_or(|&p| p < id),
                            "invalid posting order"
                        );
                        ids.push(id);
                    }
                    Postings::Small(ids)
                } else {
                    let bitmap = RoaringBitmap::deserialize_from(&mut input)?;
                    ensure!(
                        bitmap.len() == len as u64
                            && bitmap.max().is_some_and(|id| (id as usize) < self.through),
                        "invalid posting bitmap"
                    );
                    Postings::Large(Box::new(bitmap))
                };
                entries.push((label, posting));
            }
            raw_groups.push((name, entries));
        }
        let build_group =
            |(name, entries): (&str, Vec<(&str, Postings)>)| -> Result<(Box<str>, Values)> {
                let mut values = Values::with_capacity(entries.len());
                for (label, posting) in entries {
                    values.restore(keys, name, label, posting)?;
                }
                Ok((Box::from(name), values))
            };
        let built: Vec<(Box<str>, Values)> = if raw_groups.len() >= 2 && pairs >= 1024 {
            raw_groups
                .into_par_iter()
                .map(build_group)
                .collect::<Result<Vec<_>>>()?
        } else {
            raw_groups
                .into_iter()
                .map(build_group)
                .collect::<Result<Vec<_>>>()?
        };
        let mut index = Inverted::new();
        for (name, values) in built {
            ensure!(index.insert(name, values).is_none(), "duplicate label name");
        }
        let names = index
            .get(crate::model::NAME)
            .context("missing metric names")?;
        ensure!(
            input.is_empty() && names.iter().map(|(_, p)| p.len()).sum::<usize>() == self.through,
            "incomplete inverted index"
        );
        Ok(index)
    }

    pub fn restore(self, cat: &mut Catalog) {
        let prefix_crc = cat.key_crc.clone().finalize();
        if self.through != cat.len() {
            tracing::warn!(
                through = self.through,
                len = cat.len(),
                "wrong index prefix length, will rebuild inverted index"
            );
            return;
        }
        match self.decode_prefix(&cat.keys, prefix_crc) {
            Ok(postings) => {
                cat.postings = postings;
                cat.indexed_on_open = cat.len();
                cat.index_attempt.store(cat.len(), Relaxed);
            }
            Err(e) => tracing::warn!(%e,"will rebuild inverted index"),
        }
    }
}

impl Catalog {
    pub fn indexed_on_open(&self) -> usize {
        self.indexed_on_open
    }

    pub fn finish_recovery(&mut self) {
        for i in self.indexed_on_open..self.len() {
            let id = i as u32;
            self.index_key(id);
        }
    }

    pub fn index_image(&self) -> Result<Option<IndexImage>> {
        let last = self.index_attempt.load(Relaxed);
        let through = self.len();
        if through == 0 || (last != 0 && through.saturating_sub(last) < (last / 8).max(1024)) {
            return Ok(None);
        }
        // One checkpoint worker. Bound transient memory and avoid scanning a
        // high-cardinality index again until the catalog has grown materially.
        self.index_attempt.store(through, Relaxed);
        if self.label_pairs() > MAX_PAIRS {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(through as u32).to_le_bytes());
        bytes.extend_from_slice(&self.key_crc.clone().finalize().to_le_bytes());
        bytes.extend_from_slice(&(self.postings.len() as u32).to_le_bytes());
        for (name, values) in &self.postings {
            if bytes.len() + name.len() + 10 > MAX_BYTES {
                return Ok(None);
            }
            put_string(&mut bytes, name);
            bytes.extend_from_slice(&(values.len() as u32).to_le_bytes());
            for (label, posting) in values.iter() {
                let posting = posting.as_ref();
                let n = match posting {
                    Postings::Large(bitmap) => bitmap.serialized_size(),
                    _ => 4 * posting.len(),
                };
                // Reserve 2B label len + label + 4B posting len + posting + 4B footer CRC.
                if bytes.len() + label.len() + 10 + n > MAX_BYTES {
                    return Ok(None);
                }
                put_string(&mut bytes, label);
                bytes.extend_from_slice(&(posting.len() as u32).to_le_bytes());
                match posting {
                    Postings::One(id) => bytes.extend_from_slice(&id.to_le_bytes()),
                    Postings::Small(ids) => {
                        for id in ids {
                            bytes.extend_from_slice(&id.to_le_bytes())
                        }
                    }
                    Postings::Large(bitmap) => bitmap.serialize_into(&mut bytes)?,
                }
            }
        }
        let crc = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        Ok(Some(IndexImage { through, bytes }))
    }
}

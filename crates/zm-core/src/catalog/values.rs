//! Compact inverted-index value table. Each distinct label value is stored once
//! in a contiguous byte arena so posting lookups and value iteration never need
//! to reconstruct full series keys.
use super::{Keys, Postings};
use crate::model::SeriesId;
use anyhow::{Result, bail, ensure};
use hashbrown::{HashTable, hash_table::Entry};
use std::{borrow::Cow, hash::BuildHasher};

struct Value {
    offset: usize,
    len: u32,
    first: SeriesId,
    // The first ID is the entire posting for a unique value.
    many: Option<Box<Postings>>,
}

impl Value {
    #[inline]
    fn bytes<'a>(&self, arena: &'a [u8]) -> &'a [u8] {
        &arena[self.offset..self.offset + self.len as usize]
    }

    fn postings(&self) -> Cow<'_, Postings> {
        match self.many.as_deref() {
            Some(postings) => Cow::Borrowed(postings),
            None => Cow::Owned(Postings::One(self.first)),
        }
    }
}

#[derive(Default)]
pub(super) struct Values {
    arena: Vec<u8>,
    rows: HashTable<Value>,
    hasher: foldhash::fast::RandomState,
}

impl Values {
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            arena: Vec::new(),
            rows: HashTable::with_capacity(n),
            hasher: foldhash::fast::RandomState::default(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn push(&mut self, id: SeriesId, value: &str) {
        let bytes = value.as_bytes();
        let hash = self.hasher.hash_one(bytes);
        let arena = &self.arena;
        let hasher = &self.hasher;
        match self.rows.entry(
            hash,
            |r| r.bytes(arena) == bytes,
            |r| hasher.hash_one(r.bytes(arena)),
        ) {
            Entry::Occupied(mut entry) => {
                let r = entry.get_mut();
                r.many
                    .get_or_insert_with(|| Box::new(Postings::One(r.first)))
                    .push(id);
            }
            Entry::Vacant(entry) => {
                let offset = self.arena.len();
                self.arena.extend_from_slice(bytes);
                entry.insert(Value {
                    offset,
                    len: bytes.len() as u32,
                    first: id,
                    many: None,
                });
            }
        }
    }

    pub(super) fn restore(
        &mut self,
        keys: &Keys,
        name: &str,
        label: &str,
        posting: Postings,
    ) -> Result<()> {
        let first = match &posting {
            Postings::One(id) => *id,
            Postings::Small(ids) => ids[0],
            Postings::Large(bitmap) => bitmap.min().expect("nonempty posting"),
        };
        // Validate against the authoritative dictionary key, never trusting the disposable index image.
        let value = keys.label(first, name);
        ensure!(value == label, "posting does not match dictionary label");
        let bytes = value.as_bytes();
        let hash = self.hasher.hash_one(bytes);
        let arena = &self.arena;
        let hasher = &self.hasher;
        let Entry::Vacant(entry) = self.rows.entry(
            hash,
            |r| r.bytes(arena) == bytes,
            |r| hasher.hash_one(r.bytes(arena)),
        ) else {
            bail!("duplicate label value");
        };
        let offset = self.arena.len();
        self.arena.extend_from_slice(bytes);
        let mut row = Value {
            offset,
            len: bytes.len() as u32,
            first,
            many: None,
        };
        if !matches!(posting, Postings::One(_)) {
            row.many = Some(Box::new(posting));
        }
        entry.insert(row);
        Ok(())
    }

    pub(super) fn get(&self, label: &str) -> Option<Cow<'_, Postings>> {
        let bytes = label.as_bytes();
        self.rows
            .find(self.hasher.hash_one(bytes), |r| {
                r.bytes(&self.arena) == bytes
            })
            .map(Value::postings)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&str, Cow<'_, Postings>)> {
        let arena = &self.arena;
        self.rows.iter().map(move |r| {
            let value = std::str::from_utf8(r.bytes(arena)).expect("validated label value");
            (value, r.postings())
        })
    }

    pub(super) fn iter_raw(&self) -> impl Iterator<Item = (&str, SeriesId, Option<&Postings>)> {
        let arena = &self.arena;
        self.rows.iter().map(move |r| {
            let value = std::str::from_utf8(r.bytes(arena)).expect("validated label value");
            (value, r.first, r.many.as_deref())
        })
    }

    pub(super) fn iter_postings_raw(&self) -> impl Iterator<Item = (SeriesId, Option<&Postings>)> {
        self.rows.iter().map(|r| (r.first, r.many.as_deref()))
    }
}

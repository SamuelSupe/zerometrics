//! Tiered posting lists (inline singleton, small sorted Vec, or RoaringBitmap).
use super::SMALL_IDS;
use crate::model::SeriesId;
use roaring::RoaringBitmap;
use std::borrow::Cow;

#[derive(Clone)]
pub enum Postings {
    One(SeriesId),
    Small(Vec<SeriesId>),
    Large(Box<RoaringBitmap>),
}

impl Postings {
    pub(super) fn push(&mut self, id: SeriesId) {
        match self {
            Self::One(prev) => *self = Self::Small(vec![*prev, id]),
            Self::Small(v) if v.len() < SMALL_IDS => v.push(id),
            Self::Small(v) => {
                v.push(id);
                *self = Self::Large(Box::new(
                    RoaringBitmap::from_sorted_iter(v.iter().copied()).unwrap(),
                ));
            }
            Self::Large(v) => {
                v.try_push(id).expect("sorted series IDs");
            }
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Small(v) => v.len(),
            Self::Large(b) => b.len() as usize,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, id: SeriesId) -> bool {
        match self {
            Self::One(v) => *v == id,
            Self::Small(v) => v.binary_search(&id).is_ok(),
            Self::Large(b) => b.contains(id),
        }
    }

    /// O(1) inline-first intersection check using `Value`'s inline `first` SeriesId before
    /// chasing `many: Option<&Postings>`.
    #[inline]
    pub fn value_intersects_bitmap(
        first: SeriesId,
        many: Option<&Self>,
        bitmap: &RoaringBitmap,
        visible: usize,
    ) -> bool {
        if visible == 0 || (first as usize) >= visible || bitmap.is_empty() {
            return false;
        }
        if bitmap.contains(first) {
            return true;
        }
        many.is_some_and(|p| p.intersects_bitmap(bitmap, visible))
    }

    /// True if at least one ID `< visible` belongs to both `self` and `bitmap`.
    /// Uses O(1) lookup for singletons and compressed Roaring block checks for large sets.
    pub fn intersects_bitmap(&self, bitmap: &RoaringBitmap, visible: usize) -> bool {
        if bitmap.is_empty() || visible == 0 {
            return false;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => *id <= max_id && bitmap.contains(*id),
            Self::Small(v) => v
                .iter()
                .copied()
                .take_while(|&id| id <= max_id)
                .any(|id| bitmap.contains(id)),
            Self::Large(b) => {
                if b.max().is_none_or(|m| m <= max_id) {
                    !b.is_disjoint(bitmap)
                } else {
                    // Only rare when new series registered after snapshot visible limit.
                    for id in b.iter() {
                        if id > max_id {
                            break;
                        }
                        if bitmap.contains(id) {
                            return true;
                        }
                    }
                    false
                }
            }
        }
    }

    /// Return the smallest ID `< visible` belonging to both `self` and `mask` without
    /// materializing the full intersection. Iterates the smaller set for O(1) early exit.
    pub fn first_masked(&self, mask: &RoaringBitmap, visible: usize) -> Option<SeriesId> {
        if mask.is_empty() || visible == 0 {
            return None;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => (*id <= max_id && mask.contains(*id)).then_some(*id),
            Self::Small(v) => v
                .iter()
                .copied()
                .take_while(|&id| id <= max_id)
                .find(|id| mask.contains(*id)),
            Self::Large(b) => {
                if b.len() <= mask.len() {
                    b.iter()
                        .take_while(|&id| id <= max_id)
                        .find(|id| mask.contains(*id))
                } else {
                    mask.iter()
                        .take_while(|&id| id <= max_id)
                        .find(|id| b.contains(*id))
                }
            }
        }
    }

    /// Append all IDs `< visible` that also belong to `mask` into `out`.
    pub fn collect_masked(&self, mask: &RoaringBitmap, visible: usize, out: &mut Vec<SeriesId>) {
        if mask.is_empty() || visible == 0 {
            return;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => {
                if *id <= max_id && mask.contains(*id) {
                    out.push(*id);
                }
            }
            Self::Small(v) => {
                for &id in v {
                    if id > max_id {
                        break;
                    }
                    if mask.contains(id) {
                        out.push(id);
                    }
                }
            }
            Self::Large(b) => {
                for id in b.as_ref() & mask {
                    if id > max_id {
                        break;
                    }
                    out.push(id);
                }
            }
        }
    }

    pub(super) fn union(mut sets: Vec<Cow<'_, Self>>) -> Cow<'_, Self> {
        if sets.len() == 1 {
            return sets.pop().unwrap();
        }
        let mut bits = RoaringBitmap::new();
        for p in sets {
            match p.as_ref() {
                Self::Large(b) => bits |= b.as_ref(),
                _ => bits.extend(p.iter()),
            }
        }
        Cow::Owned(Self::Large(Box::new(bits)))
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = SeriesId> + '_> {
        match self {
            Self::One(id) => Box::new(std::iter::once(*id)),
            Self::Small(v) => Box::new(v.iter().copied()),
            Self::Large(b) => Box::new(b.iter()),
        }
    }
}

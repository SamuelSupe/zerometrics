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
                if b.max().is_none_or(|m| m <= max_id) || bitmap.max().is_none_or(|m| m <= max_id) {
                    !b.is_disjoint(bitmap)
                } else {
                    // Only rare when new series registered after snapshot visible limit
                    // AND caller bitmap also exceeds visible.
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

    pub fn from_sorted_ids(ids: Vec<SeriesId>) -> Self {
        match ids.len() {
            0 => Self::Small(Vec::new()),
            1 => Self::One(ids[0]),
            n if n <= SMALL_IDS => Self::Small(ids),
            _ => Self::Large(Box::new(
                RoaringBitmap::from_sorted_iter(ids).expect("sorted series IDs"),
            )),
        }
    }

    pub fn max_id(&self) -> Option<SeriesId> {
        match self {
            Self::One(id) => Some(*id),
            Self::Small(v) => v.last().copied(),
            Self::Large(b) => b.max(),
        }
    }

    pub fn to_bitmap(&self, visible: usize) -> RoaringBitmap {
        if visible == 0 {
            return RoaringBitmap::new();
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => {
                let mut b = RoaringBitmap::new();
                if *id <= max_id {
                    b.insert(*id);
                }
                b
            }
            Self::Small(v) => {
                let end = v.partition_point(|&id| id <= max_id);
                RoaringBitmap::from_sorted_iter(v[..end].iter().copied())
                    .expect("sorted posting slice")
            }
            Self::Large(b) => {
                if b.max().is_none_or(|m| m <= max_id) {
                    b.as_ref().clone()
                } else {
                    let mut out = b.as_ref().clone();
                    out.remove_range((max_id + 1)..=u32::MAX);
                    out
                }
            }
        }
    }

    pub fn union(mut sets: Vec<Cow<'_, Self>>) -> Cow<'_, Self> {
        if sets.len() == 1 {
            return sets.pop().unwrap();
        }
        // Fast path: when all sets are One/Small and bounded, merge sorted u32
        // slices directly via `kernel::postings::union` instead of unsorted
        // `RoaringBitmap::extend`. Keeps small unions as `Postings::Small` so
        // downstream intersection/difference stay in the SIMD small path.
        if sets.iter().all(|p| !matches!(p.as_ref(), Self::Large(_))) {
            let total: usize = sets.iter().map(|p| p.len()).sum();
            if total == 0 {
                return Cow::Owned(Self::Small(Vec::new()));
            }
            if total <= 8192 {
                let mut merged = Self::merge_small_sets(&sets);
                return match merged.len() {
                    1 => Cow::Owned(Self::One(merged[0])),
                    n if n <= SMALL_IDS => Cow::Owned(Self::Small(merged)),
                    _ => Cow::Owned(Self::Large(Box::new(
                        RoaringBitmap::from_sorted_iter(merged.drain(..))
                            .expect("union yields strictly sorted IDs"),
                    ))),
                };
            }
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

    fn merge_small_sets(sets: &[Cow<'_, Self>]) -> Vec<SeriesId> {
        fn as_slice(p: &Postings) -> &[u32] {
            match p {
                Postings::One(id) => std::slice::from_ref(id),
                Postings::Small(v) => v.as_slice(),
                Postings::Large(_) => unreachable!("filtered to non-Large"),
            }
        }
        // Round 1: pair up borrowed slices directly with zero input clones.
        let mut level: Vec<Vec<SeriesId>> = Vec::with_capacity(sets.len().div_ceil(2));
        let mut i = 0;
        while i < sets.len() {
            if i + 1 < sets.len() {
                let a = as_slice(sets[i].as_ref());
                let b = as_slice(sets[i + 1].as_ref());
                let mut out = vec![0u32; a.len() + b.len()];
                let n = crate::kernel::postings::union(a, b, &mut out);
                out.truncate(n);
                level.push(out);
                i += 2;
            } else {
                level.push(as_slice(sets[i].as_ref()).to_vec());
                i += 1;
            }
        }
        // Balanced binary-tree reduction for O(N log K) work.
        while level.len() > 1 {
            let mut next = Vec::with_capacity(level.len().div_ceil(2));
            let mut it = level.into_iter();
            while let Some(a) = it.next() {
                if let Some(b) = it.next() {
                    let mut out = vec![0u32; a.len() + b.len()];
                    let n = crate::kernel::postings::union(&a, &b, &mut out);
                    out.truncate(n);
                    next.push(out);
                } else {
                    next.push(a);
                }
            }
            level = next;
        }
        level.pop().unwrap_or_default()
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = SeriesId> + '_> {
        match self {
            Self::One(id) => Box::new(std::iter::once(*id)),
            Self::Small(v) => Box::new(v.iter().copied()),
            Self::Large(b) => Box::new(b.iter()),
        }
    }
}

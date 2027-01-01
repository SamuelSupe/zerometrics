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

fn vis_max(v: usize) -> Option<u32> {
    (v > 0).then(|| (v - 1).min(u32::MAX as usize) as u32)
}

impl Postings {
    pub(super) fn push(&mut self, id: SeriesId) {
        match self {
            Self::One(p) => *self = Self::Small(vec![*p, id]),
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
    pub(super) fn first_id(&self) -> SeriesId {
        match self {
            Self::One(id) => *id,
            Self::Small(v) => v[0],
            Self::Large(b) => b.min().unwrap(),
        }
    }
    pub fn max_id(&self) -> Option<SeriesId> {
        match self {
            Self::One(id) => Some(*id),
            Self::Small(v) => v.last().copied(),
            Self::Large(b) => b.max(),
        }
    }
    pub fn value_intersects_bitmap(
        first: SeriesId,
        many: Option<&Self>,
        bmp: &RoaringBitmap,
        vis: usize,
    ) -> bool {
        vis > 0
            && (first as usize) < vis
            && !bmp.is_empty()
            && (bmp.contains(first) || many.is_some_and(|p| p.intersects_bitmap(bmp, vis)))
    }
    pub fn intersects_bitmap(&self, bmp: &RoaringBitmap, vis: usize) -> bool {
        let Some(m) = vis_max(vis).filter(|_| !bmp.is_empty()) else {
            return false;
        };
        if let Self::Large(b) = self
            && (b.max().is_none_or(|x| x <= m) || bmp.max().is_none_or(|x| x <= m))
        {
            return !b.is_disjoint(bmp);
        }
        self.first_masked(bmp, vis).is_some()
    }
    pub fn first_masked(&self, mask: &RoaringBitmap, vis: usize) -> Option<SeriesId> {
        let m = vis_max(vis).filter(|_| !mask.is_empty())?;
        if let Self::Large(b) = self
            && b.len() > mask.len()
        {
            return mask
                .iter()
                .take_while(|&id| id <= m)
                .find(|&id| b.contains(id));
        }
        self.iter()
            .take_while(|&id| id <= m)
            .find(|&id| mask.contains(id))
    }
    pub fn collect_masked(&self, mask: &RoaringBitmap, vis: usize, out: &mut Vec<SeriesId>) {
        let Some(m) = vis_max(vis).filter(|_| !mask.is_empty()) else {
            return;
        };
        if let Self::Large(b) = self {
            out.extend((b.as_ref() & mask).into_iter().take_while(|&id| id <= m));
        } else {
            out.extend(
                self.iter()
                    .take_while(|&id| id <= m)
                    .filter(|&id| mask.contains(id)),
            );
        }
    }
    pub fn from_sorted_ids(ids: Vec<SeriesId>) -> Self {
        match ids.len() {
            0 => Self::Small(Vec::new()),
            1 => Self::One(ids[0]),
            n if n <= SMALL_IDS => Self::Small(ids),
            _ => Self::Large(Box::new(
                RoaringBitmap::from_sorted_iter(ids).expect("sorted IDs"),
            )),
        }
    }
    pub fn to_bitmap(&self, vis: usize) -> RoaringBitmap {
        let Some(m) = vis_max(vis) else {
            return RoaringBitmap::new();
        };
        match self {
            Self::Large(b) => {
                let mut out = b.as_ref().clone();
                if b.max().is_some_and(|x| x > m) {
                    out.remove_range((m + 1)..=u32::MAX);
                }
                out
            }
            _ => RoaringBitmap::from_sorted_iter(self.iter().take_while(|&id| id <= m))
                .expect("sorted"),
        }
    }
    pub(super) fn append_strictly_greater(self, tail: &Self) -> Self {
        if self.len() + tail.len() <= SMALL_IDS {
            return Self::from_sorted_ids(self.iter().chain(tail.iter()).collect());
        }
        let mut bits = match self {
            Self::Large(b) => *b,
            o => RoaringBitmap::from_sorted_iter(o.iter()).expect("sorted base"),
        };
        match tail {
            Self::Large(b) => bits |= b.as_ref(),
            o => o.iter().for_each(|id| {
                bits.try_push(id).expect("sorted tail");
            }),
        }
        Self::Large(Box::new(bits))
    }
    pub fn union(mut sets: Vec<Cow<'_, Self>>) -> Cow<'_, Self> {
        if sets.len() == 1 {
            return sets.pop().unwrap();
        }
        let small = sets
            .iter()
            .all(|p| !matches!(p.as_ref(), Self::Large(_)))
            .then(|| sets.iter().map(|p| p.len()).sum::<usize>());
        if small == Some(0) {
            return Cow::Owned(Self::Small(Vec::new()));
        }
        if small.is_some_and(|t| t <= 8192) {
            let mut lvl: Vec<Vec<u32>> = sets.iter().map(|p| p.iter().collect()).collect();
            while lvl.len() > 1 {
                lvl = lvl
                    .chunks(2)
                    .map(|c| {
                        let [a, b] = c else { return c[0].clone() };
                        let mut out = vec![0; a.len() + b.len()];
                        let n = crate::kernel::postings::union(a, b, &mut out);
                        out.truncate(n);
                        out
                    })
                    .collect();
            }
            return Cow::Owned(Self::from_sorted_ids(lvl.pop().unwrap_or_default()));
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

//! Shared `#[repr(C)]` POD layouts exchanged between Zerolang native leaves
//! (`zm-core::kernel`) and the storage engine (`zm-storage`).
use crate::model::{DELTA, SampleRef};

#[inline]
fn le_u32(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}

#[inline]
fn le_u64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

#[derive(Clone, Copy)]
#[repr(C, packed(4))]
pub struct Row {
    pub ts: i64,
    pub value: u64,
    pub prev: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[repr(C)]
pub struct Last {
    pub ts: i64,
    pub sub_ns: u32,
    pub flags: u32,
}

const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Last>() == 16 && offset_of!(Last, ts) == 0);
    assert!(offset_of!(Last, sub_ns) == 8 && offset_of!(Last, flags) == 12);
    assert!(size_of::<Row>() == 20 && offset_of!(Row, ts) == 0);
    assert!(offset_of!(Row, value) == 8 && offset_of!(Row, prev) == 16);
};

impl Default for Last {
    fn default() -> Self {
        Self {
            ts: i64::MIN,
            sub_ns: 0,
            flags: 0,
        }
    }
}

impl Last {
    pub fn from_sample(p: SampleRef<'_>) -> Self {
        Self {
            ts: p.ts,
            sub_ns: p.detail.get(9..13).map(le_u32).unwrap_or(0),
            flags: u32::from(p.flags()),
        }
    }
    pub fn end_ns(self) -> i128 {
        self.ts as i128 * 1_000_000 + self.sub_ns as i128
    }
    pub fn is_delta(self) -> bool {
        self.flags & u32::from(DELTA) != 0
    }
}

/// A checked value window, including its first literal. For uncompressed
/// indexed runs, the remaining words are full-width literals XORed with zero.
#[derive(Clone, Copy)]
pub struct Run<'a> {
    bytes: &'a [u8],
    count: usize,
    pub width: usize,
    pub offset: usize,
    pub base: u64,
}

impl<'a> Run<'a> {
    pub fn new(bytes: &'a [u8], count: usize, width: usize, offset: usize, base: u64) -> Self {
        if count > 0 {
            assert!(
                width <= 8
                    && (width == 0 || offset <= 8 - width)
                    && bytes.len() >= 8 + (count - 1).saturating_mul(width),
                "invalid packed run layout"
            );
        }
        Self {
            bytes,
            count,
            width,
            offset,
            base,
        }
    }

    pub fn literal(values: &'a [[u8; 8]]) -> Self {
        Self {
            bytes: values.as_flattened(),
            count: values.len(),
            width: 8,
            offset: 0,
            base: 0,
        }
    }

    #[cfg(zero_native)]
    pub fn deltas(self) -> &'a [u8] {
        self.bytes.get(8..).unwrap_or(&[])
    }

    pub fn words(self) -> impl ExactSizeIterator<Item = u64> + 'a {
        (0..self.count).map(move |i| {
            if i == 0 || self.width == 0 {
                return le_u64(self.bytes);
            }
            // Read the eight bytes ending at this delta. The first literal
            // provides the prefix, so no load crosses a record edge.
            let end = 8 + i * self.width;
            let xor = le_u64(&self.bytes[end - 8..end]) >> (8 * (8 - self.width));
            self.base ^ (xor << (8 * self.offset))
        })
    }
}

//! The same exact value window is used for a run of consecutive IDs in
//! standalone WAL frames and in indexed cluster WAL entries. The enclosing record
//! carries the count, starting ID and timestamp.
use super::{MAX_RUN, le_u64};
use crate::kernel;
use anyhow::{Result, ensure};

pub const LENGTHS: std::ops::RangeInclusive<usize> = 16..=MAX_RUN;

pub struct Window {
    offset: usize,
    width: usize,
}

impl Window {
    pub fn from_mask(mask: u64) -> Option<Self> {
        let offset = if mask == 0 {
            0
        } else {
            mask.trailing_zeros() as usize / 8
        };
        let width = 8 - mask.leading_zeros() as usize / 8 - offset;
        (width <= 6).then_some(Self { offset, width })
    }

    pub fn append(&self, out: &mut Vec<u8>, values: &[u64]) {
        let base = values[0];
        out.push((self.offset << 4 | self.width) as u8);
        out.extend_from_slice(&base.to_le_bytes());
        if self.width > 0 {
            kernel::pack(out, &values[1..], base, self.offset, self.width);
        }
    }
}

pub use crate::layout::Run;

pub fn take<'a>(data: &mut &'a [u8], count: usize) -> Result<Run<'a>> {
    ensure!(
        LENGTHS.contains(&count) && data.len() >= 9,
        "invalid packed WAL run"
    );
    let offset = (data[0] >> 4) as usize;
    let width = (data[0] & 15) as usize;
    ensure!(
        width <= 6 && offset + width <= 8 && (width != 0 || offset == 0),
        "invalid packed WAL window"
    );
    let size = 9 + (count - 1) * width;
    ensure!(data.len() >= size, "truncated packed WAL values");
    let (body, rest) = data.split_at(size);
    *data = rest;
    Ok(Run::new(
        &body[1..],
        count,
        width,
        offset,
        le_u64(&body[1..]),
    ))
}

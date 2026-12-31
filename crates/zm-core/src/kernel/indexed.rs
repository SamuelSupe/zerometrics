//! Expand committed, range-checked scalar runs from the indexed local WAL.
//! Scatter records and every dictionary decision remain outside the leaf.
use crate::{
    layout::Run,
    model::{Batch, Input, SeriesId},
};

pub fn expand(batch: &mut Batch, first: SeriesId, ts: i64, run: Run<'_>) {
    let out = batch.reset_resolved();
    let words = run.words();
    out.reserve(words.len());
    #[cfg(zero_native)]
    if run.deltas().len() >= 80 && super::byte_shuffle_enabled() {
        // The first value is always literal, even when the rest are XOR deltas.
        out.push(Input::resolved(first, ts, run.words().next().unwrap()));
        native::consume(out, first, ts, run);
    }
    let consumed = out.len();
    out.extend(
        words
            .enumerate()
            .skip(consumed)
            .map(|(i, bits)| Input::resolved(first + i as u32, ts, bits)),
    );
}

#[cfg(zero_native)]
mod native {
    use super::*;
    link_leaves!("indexed_expand");

    #[repr(C)]
    struct Params {
        indices: [u8; 16],
        base: [u64; 2],
        even: [u64; 2],
        odd: [u64; 2],
        advance: [u64; 2],
    }

    unsafe extern "C" {
        fn zm_indexed_expand(
            dst: *mut Input,
            bytes: usize,
            src: *const u8,
            stride: usize,
            params: *const Params,
        ) -> usize;
    }

    pub(super) fn consume(out: &mut Vec<Input>, first: SeriesId, ts: i64, run: Run<'_>) {
        const { assert!(size_of::<Params>() == 80) };
        static MASKS: [[[u8; 16]; 8]; 8] = crate::kernel::unpack::masks();
        let mut data = run.deltas();
        let mut params = Params {
            indices: MASKS[run.width - 1][run.offset],
            base: [run.base; 2],
            even: [0, ts as u64],
            odd: [0, ts as u64],
            advance: [2, 0],
        };
        while data.len() >= 80 {
            let bytes = (data.len() - 16).min(800) & !15;
            let n = bytes / 8;
            let start = out.len();
            let id = u64::from(first) + start as u64;
            params.even[0] = id;
            params.odd[0] = id + 1;
            let space = &mut out.spare_capacity_mut()[..n];
            called!(INDEXED_EXPAND);
            // SAFETY: the checked run has 1..=8 bytes per delta. Each
            // 16-byte unit emits two 40-byte Inputs in disjoint spare space.
            // The real input includes the contract's entire 16-byte lookahead.
            let written = unsafe {
                zm_indexed_expand(
                    space.as_mut_ptr().cast(),
                    bytes,
                    data.as_ptr(),
                    run.width * 2,
                    &params,
                )
            };
            assert_eq!(written, bytes);
            // SAFETY: every field, including both zero lengths, is initialized.
            unsafe { out.set_len(start + n) };
            data = &data[n * run.width..];
        }
    }
}

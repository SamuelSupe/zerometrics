//! Expand committed scalar runs from the indexed local WAL.
use crate::{
    layout::Run,
    model::{Batch, Input, SeriesId},
};

pub fn expand(batch: &mut Batch, first: SeriesId, ts: i64, run: Run<'_>) {
    let (out, words) = (batch.reset_resolved(), run.words());
    let count = words.len();
    if count == 0 {
        return;
    }
    assert!(
        u32::try_from(count - 1)
            .ok()
            .and_then(|o| first.checked_add(o))
            .is_some(),
        "indexed run id overflow"
    );
    out.reserve(count);
    #[cfg(zero_native)]
    if run.width > 0 && run.deltas().len() >= 80 && super::byte_shuffle_enabled() {
        assert!(
            (1..=8).contains(&run.width)
                && run.offset <= 8 - run.width
                && run.deltas().len() >= (count - 1) * run.width
        );
        out.push(Input::resolved(first, ts, run.words().next().unwrap()));
        native::consume(out, first, ts, run, count);
    }
    let done = out.len();
    out.extend(
        words
            .enumerate()
            .skip(done)
            .map(|(i, bits)| Input::resolved(first + i as u32, ts, bits)),
    );
}

#[cfg(zero_native)]
mod native {
    use super::*;
    use crate::kernel::ffi;
    c_abi! { struct Params { indices: [u8; 16], base: [u64; 2], even: [u64; 2], odd: [u64; 2], advance: [u64; 2] } }

    pub(super) fn consume(
        out: &mut Vec<Input>,
        first: SeriesId,
        ts: i64,
        run: Run<'_>,
        count: usize,
    ) {
        const { assert!(size_of::<Params>() == 80) }
        static MASKS: [[[u8; 16]; 8]; 8] = crate::kernel::unpack::masks();
        let mut data = &run.deltas()[..(count - 1) * run.width];
        let mut p = Params {
            indices: MASKS[run.width - 1][run.offset],
            base: [run.base; 2],
            even: [0, ts as u64],
            odd: [0, ts as u64],
            advance: [2, 0],
        };
        while data.len() >= 80 {
            let (bytes, start) = ((data.len() - 16).min(800) & !15, out.len());
            let n = bytes / 8;
            if start + n > count {
                break;
            }
            let id = u64::from(first) + start as u64;
            (p.even[0], p.odd[0]) = (id, id + 1);
            called!(INDEXED_EXPAND);
            let w = unsafe {
                ffi::zm_indexed_expand(
                    out.spare_capacity_mut()[..n].as_mut_ptr().cast(),
                    bytes,
                    data.as_ptr(),
                    run.width * 2,
                    (&raw const p).cast(),
                )
            };
            assert_eq!(w, bytes);
            unsafe {
                out.set_len(start + n);
            }
            data = &data[n * run.width..];
        }
    }
}

//! Fast path for eight consecutive Remote Write v1 scalar samples with a
//! fixed64 value followed by a six-byte timestamp. Other protobuf encodings
//! stay on the general decoder, including omitted zero fields.
#[cfg(zero_native)]
use crate::model::{Batch, Input, Key, MAX_POINTS};

#[cfg(zero_native)]
link_leaves!("rw_samples", "rw_v2_samples");
#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_rw_samples(wire: *const u8, rows: *mut Input, key: *const Key) -> u64;
    fn zm_rw_v2_samples(wire: *const u8, rows: *mut Input, arena: *mut u8, meta: *const u64)
    -> u64;
}

#[cfg(zero_native)]
pub fn group(batch: &mut Batch, key: Key, wire: &mut &[u8]) -> bool {
    const N: usize = 8;
    const FRAME: usize = 18 * N;
    if wire.len() < FRAME
        || !wire.starts_with(&[18, 16, 9])
        || batch.len() > MAX_POINTS - N
        || !super::enabled()
    {
        return false;
    }
    let rows = &mut batch.points;
    let start = rows.len();
    rows.reserve(N);
    called!(RW_SAMPLES);
    // SAFETY: the ABI assertions in model.rs bind the 40-byte Input and
    // 16-byte Key layouts. The input has 144 readable bytes. The eight
    // reserved rows cannot alias wire or key. The leaf writes every field
    // on success. No partial output is published when any tag mismatches.
    unsafe {
        if zm_rw_samples(wire.as_ptr(), rows.as_mut_ptr().add(start), &key) != 0 {
            return false;
        }
        rows.set_len(start + N);
    }
    *wire = &wire[FRAME..];
    true
}

/// Fast path for eight consecutive Remote Write v2 scalar samples carrying
/// a 6-byte varint `start_timestamp` alongside a fixed64 value and 6-byte timestamp.
#[cfg(zero_native)]
pub fn group_v2_st(batch: &mut Batch, key: Key, wire: &mut &[u8]) -> bool {
    const N: usize = 8;
    const FRAME: usize = 25 * N;
    const DETAIL: usize = 13 * N;
    if wire.len() < FRAME
        || !wire.starts_with(&[18, 23, 9])
        || batch.len() > MAX_POINTS - N
        || !super::enabled()
    {
        return false;
    }
    let Ok(base_off) = u32::try_from(batch.arena.len()) else {
        return false;
    };
    if base_off.checked_add(DETAIL as u32).is_none() {
        return false;
    }
    // Pack Key's two 64-bit words + base_arena_offset into 24-byte meta.
    let key_words: [u64; 2] = unsafe { std::mem::transmute(key) };
    let meta = [key_words[0], key_words[1], u64::from(base_off)];
    let row_start = batch.points.len();
    let arena_start = batch.arena.len();
    batch.points.reserve(N);
    batch.arena.reserve(DETAIL);
    called!(RW_V2_SAMPLES);
    // SAFETY: ABI assertions in model.rs bind 40B Input and 16B Key; wire has 200 readable bytes;
    // reserved rows (320B) and arena (104B) are disjoint from wire and meta.
    // On failure (nonzero return), neither Vec length is advanced so no partial writes are visible.
    unsafe {
        if zm_rw_v2_samples(
            wire.as_ptr(),
            batch.points.as_mut_ptr().add(row_start),
            batch.arena.as_mut_ptr().add(arena_start),
            meta.as_ptr(),
        ) != 0
        {
            return false;
        }
        batch.points.set_len(row_start + N);
        batch.arena.set_len(arena_start + DETAIL);
    }
    *wire = &wire[FRAME..];
    true
}

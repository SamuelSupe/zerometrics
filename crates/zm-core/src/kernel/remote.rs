//! Fast paths for 8 consecutive Remote Write v1/v2 fixed64 scalar samples.
use super::ffi;
use crate::model::{Batch, Key, MAX_POINTS};

fn ready(batch: &Batch, wire: &[u8], frame: usize, prefix: &[u8; 3]) -> bool {
    wire.len() >= frame
        && wire.starts_with(prefix)
        && batch.len() <= MAX_POINTS - 8
        && super::enabled()
}

pub fn group(batch: &mut Batch, key: Key, wire: &mut &[u8]) -> bool {
    if !ready(batch, wire, 144, &[18, 16, 9]) {
        return false;
    }
    let start = batch.points.len();
    batch.points.reserve(8);
    called!(RW_SAMPLES);
    unsafe {
        if ffi::zm_rw_samples(wire.as_ptr(), batch.points.as_mut_ptr().add(start), &key) != 0 {
            return false;
        }
        batch.points.set_len(start + 8);
    }
    *wire = &wire[144..];
    true
}

pub fn group_v2_st(batch: &mut Batch, key: Key, wire: &mut &[u8]) -> bool {
    if !ready(batch, wire, 200, &[18, 23, 9]) {
        return false;
    }
    let Some(base) = u32::try_from(batch.arena.len())
        .ok()
        .filter(|b| b.checked_add(104).is_some())
    else {
        return false;
    };
    let kw = key.words();
    let (meta, rs, ars) = (
        [kw[0], kw[1], u64::from(base)],
        batch.points.len(),
        batch.arena.len(),
    );
    batch.points.reserve(8);
    batch.arena.reserve(104);
    called!(RW_V2_SAMPLES);
    unsafe {
        if ffi::zm_rw_v2_samples(
            wire.as_ptr(),
            batch.points.as_mut_ptr().add(rs),
            batch.arena.as_mut_ptr().add(ars),
            meta.as_ptr(),
        ) != 0
        {
            return false;
        }
        batch.points.set_len(rs + 8);
        batch.arena.set_len(ars + 104);
    }
    *wire = &wire[200..];
    true
}

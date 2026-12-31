//! Packed WAL runs and the original single-point and raw-run formats.
//! All three can occur in the same checksummed frame.
pub mod packed;

use super::{
    head::{EXTRA, LATE, MASK},
    journal::{le_u32, le_u64},
};
use crate::{
    kernel,
    model::{SampleRef, SeriesId, check_detail},
};
use anyhow::{Result, ensure};

// MASK is the first number outside the ID space. Combining it with the
// late bit reserves a second tag without reinterpreting any valid row.
const PACKED: u32 = MASK | LATE;
pub(super) const MAX_RUN: usize = 4096;

#[derive(Default)]
pub(super) struct Encoder {
    out: Vec<u8>,
    values: Vec<u64>,
    first: SeriesId,
    ts: i64,
}

impl Encoder {
    pub fn clear(&mut self) {
        self.values.clear();
        self.out.clear();
    }

    #[inline]
    pub fn push(&mut self, id: SeriesId, p: SampleRef<'_>, late: bool) {
        debug_assert!(id < MASK);
        if late || !p.detail.is_empty() {
            self.flush();
            encode(&mut self.out, id, p, late);
            return;
        }
        let n = self.values.len();
        if n != 0 && (n == MAX_RUN || id != self.first + n as u32 || p.ts != self.ts) {
            self.flush();
        }
        if self.values.is_empty() {
            self.first = id;
            self.ts = p.ts;
        }
        self.values.push(p.bits);
    }

    pub fn frame(&mut self) -> &[u8] {
        self.flush();
        &self.out
    }

    pub fn push_run(&mut self, id: SeriesId, ts: i64, words: &[u64], mask: u64) {
        debug_assert!((16..=MAX_RUN).contains(&words.len()));
        self.flush();
        emit_run(&mut self.out, id, ts, words, mask);
    }

    fn flush(&mut self) {
        let n = self.values.len();
        if n == 0 {
            return;
        }
        let base = self.values[0];
        if n == 1 {
            encode(
                &mut self.out,
                self.first,
                SampleRef {
                    ts: self.ts,
                    bits: base,
                    detail: &[],
                },
                false,
            );
        } else {
            // Short runs stay in the legacy layout. For longer runs drop
            // only byte positions known identical to the first raw value.
            let mask = if n >= 16 {
                kernel::variation(&self.values)
            } else {
                u64::MAX
            };
            emit_run(&mut self.out, self.first, self.ts, &self.values, mask);
        }
        self.values.clear();
    }
}

fn emit_run(out: &mut Vec<u8>, first: SeriesId, ts: i64, values: &[u64], mask: u64) {
    let n = values.len();
    let window = packed::Window::from_mask(mask);
    let tag = if window.is_some() { PACKED } else { MASK };
    out.reserve(20 + n * 8);
    out.extend_from_slice(&tag.to_le_bytes());
    out.extend_from_slice(&first.to_le_bytes());
    out.extend_from_slice(&(n as u32).to_le_bytes());
    out.extend_from_slice(&ts.to_le_bytes());
    if let Some(window) = window {
        window.append(out, values);
    } else {
        for word in values {
            out.extend_from_slice(&word.to_le_bytes());
        }
    }
}

/// WAL record layout: tagged id, milliseconds, float bits, optional detail bytes.
/// The high bits keep the common floating-point path at 20 bytes.
#[inline]
fn encode(out: &mut Vec<u8>, id: SeriesId, p: SampleRef<'_>, late: bool) {
    let tag = id | if late { LATE } else { 0 } | if p.detail.is_empty() { 0 } else { EXTRA };
    out.reserve(20);
    out.extend_from_slice(&tag.to_le_bytes());
    out.extend_from_slice(&p.ts.to_le_bytes());
    out.extend_from_slice(&p.bits.to_le_bytes());
    if !p.detail.is_empty() {
        out.extend_from_slice(&(p.detail.len() as u32).to_le_bytes());
        out.extend_from_slice(p.detail);
    }
}

pub fn decode<'a>(
    mut data: &'a [u8],
    mut visit: impl FnMut(SeriesId, SampleRef<'a>, bool) -> Result<()>,
) -> Result<()> {
    while !data.is_empty() {
        ensure!(data.len() >= 20, "truncated WAL record");
        let tag = le_u32(data);
        if tag == MASK || tag == PACKED {
            let first = le_u32(&data[4..]);
            let n = le_u32(&data[8..]);
            let ts = le_u64(&data[12..]) as i64;
            ensure!(
                n >= 2 && first.checked_add(n).is_some_and(|end| end <= MASK),
                "invalid WAL series run"
            );
            data = &data[20..];
            if tag == PACKED {
                for (id, bits) in
                    (first..first + n).zip(packed::take(&mut data, n as usize)?.words())
                {
                    visit(
                        id,
                        SampleRef {
                            ts,
                            bits,
                            detail: &[],
                        },
                        false,
                    )?;
                }
                continue;
            }
            ensure!(n as usize <= data.len() / 8, "truncated WAL values");
            for id in first..first + n {
                let bits = le_u64(data);
                data = &data[8..];
                visit(
                    id,
                    SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    },
                    false,
                )?;
            }
            continue;
        }
        ensure!(tag & MASK != MASK, "reserved WAL tag");
        let ts = le_u64(&data[4..]) as i64;
        let bits = le_u64(&data[12..]);
        data = &data[20..];
        let mut detail: &[u8] = &[];
        if tag & EXTRA != 0 {
            ensure!(data.len() >= 4, "short detail record");
            let n = le_u32(data) as usize;
            ensure!(n > 0 && n <= data.len() - 4, "truncated detail");
            detail = &data[4..n + 4];
            check_detail(detail)?;
            data = &data[4 + n..];
        }
        visit(tag & MASK, SampleRef { ts, bits, detail }, tag & LATE != 0)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::DELTA, storage::head::Head};

    #[test]
    fn packed_runs_preserve_every_raw_bit_across_windows_and_frame_boundaries() {
        let mut encoder = Encoder::default();
        for width in 0..=8 {
            for offset in 0..=8 - width {
                let mask = if width == 0 {
                    0
                } else {
                    (u64::MAX >> (64 - 8 * width)) << (8 * offset)
                };
                let mut expected = Vec::new();
                for (id, seed) in (0..MAX_RUN + 21).zip(0u64..) {
                    let bits = crate::kernel::STALE_BITS
                        ^ (mask & seed.wrapping_mul(0xf7d1_a861_8ba9_4cd5));
                    encoder.push(
                        id as u32,
                        SampleRef {
                            ts: -13,
                            bits,
                            detail: &[],
                        },
                        false,
                    );
                    expected.push(bits);
                }
                encoder.push(13, SampleRef::float(-1, -0.), true);
                let frame = encoder.frame();
                if width <= 6 {
                    assert_eq!(le_u32(frame), PACKED);
                    assert_eq!(frame[20] as usize & 15, width);
                    assert!(frame.len() < expected.len() * 8);
                }
                let mut actual = Vec::new();
                decode(frame, |id, p, late| {
                    if late {
                        assert_eq!((id, p.ts, p.bits), (13, -1, (-0f64).to_bits()));
                    } else {
                        assert_eq!((id as usize, p.ts), (actual.len(), -13));
                        actual.push(p.bits);
                    }
                    Ok(())
                })
                .unwrap();
                assert_eq!(actual, expected);
                encoder.clear();
            }
        }
    }

    #[test]
    fn invalid_or_incomplete_packed_runs_reject_before_visiting_rows() {
        let mut encoder = Encoder::default();
        for id in 0..129 {
            encoder.push(
                id,
                SampleRef {
                    ts: 1,
                    bits: (id as u64) * 0x1_0123_4567,
                    detail: &[],
                },
                false,
            );
        }
        let frame = encoder.frame();
        assert_eq!(le_u32(frame), PACKED);
        let rejected = |data: &[u8]| {
            assert!(decode(data, |_, _, _| panic!("published a damaged run")).is_err())
        };
        for end in 1..frame.len() {
            rejected(&frame[..end]);
        }
        for bad in [0x10, 0x17, 0x55, 0x81, 0xff] {
            let mut bytes = frame.to_vec();
            bytes[20] = bad;
            rejected(&bytes);
        }
        for count in [0, 1, 15, MAX_RUN as u32 + 1, u32::MAX] {
            let mut bytes = frame.to_vec();
            bytes[8..12].copy_from_slice(&count.to_le_bytes());
            rejected(&bytes);
        }
    }

    #[test]
    fn runs_keep_raw_bits_and_stop_at_gaps_late_points_and_detail_records() {
        let mut detail = [0; crate::model::DETAIL_HEADER];
        detail[0] = DELTA;
        let points = [
            (0, SampleRef::float(10, -0.), false),
            (
                1,
                SampleRef::float(10, f64::from_bits(crate::kernel::STALE_BITS)),
                false,
            ),
            (2, SampleRef::float(10, f64::INFINITY), false),
            (3, SampleRef::float(10, 12.), true),
            (
                4,
                SampleRef {
                    ts: 10,
                    bits: 17,
                    detail: &detail,
                },
                false,
            ),
            (5, SampleRef::float(10, 71.), false),
            (7, SampleRef::float(10, 72.), false),
            (8, SampleRef::float(11, 81.), false),
            (9, SampleRef::float(11, 82.), false),
        ];
        let mut encoder = Encoder::default();
        for (id, p, late) in points {
            encoder.push(id, p, late);
        }
        let data = encoder.frame();
        let mut restored = vec![];
        decode(data, |id, p, late| {
            restored.push((id, p, late));
            Ok(())
        })
        .unwrap();
        assert_eq!(restored, points);
    }

    #[test]
    fn replay_rejects_a_truncated_or_wrapping_run_before_publishing_any_part() {
        let mut encoder = Encoder::default();
        for id in MASK - 3..MASK {
            encoder.push(id, SampleRef::float(1, 3.), false);
        }
        let mut data = encoder.frame().to_vec();
        let mut seen = vec![];
        decode(&data, |id, _, _| {
            seen.push(id);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, [MASK - 3, MASK - 2, MASK - 1]);
        for end in 1..data.len() {
            assert!(decode(&data[..end], |_, _, _| panic!("published a partial run")).is_err());
        }
        for n in [0, 1, 4, u32::MAX] {
            data[8..12].copy_from_slice(&n.to_le_bytes());
            assert!(decode(&data, |_, _, _| panic!("published a corrupt run")).is_err());
        }
    }

    #[test]
    fn late_insertion_never_changes_existing_snapshot() {
        let mut h = Head::new();
        let mut record = Vec::new();
        for (t, v, late) in [(10, 2., false), (30, 3., false), (20, 4., true)] {
            encode(&mut record, 42, SampleRef::float(t, v), late);
        }
        decode(&record, |id, p, late| {
            h.append(id, p, late);
            Ok(())
        })
        .unwrap();
        let mut out = vec![];
        h.collect(42, 2, 0, 100, &mut out);
        assert_eq!(out.iter().map(|p| p.ts).collect::<Vec<_>>(), [10, 30]);
        h.collect(42, 3, 20, 20, &mut out);
        assert_eq!(out[2].value(), 4.);
    }
}

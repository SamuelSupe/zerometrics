//! Compact only plain rows. Time grids, stale markers, signed zero and
//! noncanonical NaN payloads use the same bitwise codec as sealed blocks.
use super::{DETAIL, decode_body, encode, header, try_regular};
use crate::model::SampleRef;
use anyhow::{Context, Result, ensure};

const GROUP: usize = 4096;

#[derive(Default)]
pub struct Columns {
    refs: Vec<SampleRef<'static>>,
    words: Vec<u64>,
}

impl Columns {
    // A short affine run can already use the native pair expander at ten
    // points. Smaller rows retain the direct representation in both directions.
    pub const MIN_POINTS: usize = 10;

    pub fn pack(&mut self, pairs: &[[u64; 2]], out: &mut Vec<u8>) -> Result<()> {
        ensure!(!pairs.is_empty(), "invalid output column");
        for block in pairs.chunks(GROUP) {
            self.refs.clear();
            self.refs.extend(block.iter().map(|&[t, bits]| SampleRef {
                ts: t as i64,
                bits,
                detail: &[],
            }));
            let offset = out.len();
            out.extend_from_slice(&[0; 4]);
            if !try_regular(&self.refs, out, &mut self.words) {
                encode(&self.refs, out, &mut self.words)?;
            }
            let n = (out.len() - offset - 4) as u32;
            out[offset..offset + 4].copy_from_slice(&n.to_le_bytes());
        }
        Ok(())
    }

    pub fn unpack(
        mut body: &[u8],
        points: usize,
        scratch: &mut Vec<[u64; 2]>,
        mut emit: impl FnMut(&[[u64; 2]]),
    ) -> Result<()> {
        ensure!(points > 0, "empty wire column");
        for first in (0..points).step_by(GROUP) {
            let n = u32::from_le_bytes(
                body.split_off(..4)
                    .context("missing column length")?
                    .try_into()?,
            ) as usize;
            let bytes = body.split_off(..n).context("short column")?;
            let parsed = header(bytes, i64::MIN, i64::MAX)?.context("missing column")?;
            let count = (points - first).min(GROUP);
            ensure!(
                parsed.n == count && parsed.flags & DETAIL == 0,
                "incorrect scan column shape"
            );
            scratch.clear();
            decode_body(parsed, i64::MIN, i64::MAX, scratch, false)?;
            ensure!(scratch.len() == count, "incomplete scan column");
            emit(scratch);
        }
        ensure!(body.is_empty(), "trailing scan blocks");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_blocks_and_short_tails() {
        let mut codec = Columns::default();
        let mut scratch = Vec::new();
        for len in [
            1,
            Columns::MIN_POINTS - 1,
            Columns::MIN_POINTS,
            Columns::MIN_POINTS + 1,
            23,
            24,
            31,
            96,
            127,
            128,
            129,
            GROUP - 1,
            GROUP,
            GROUP + 9,
        ] {
            for kind in 0..4 {
                let expected: Vec<_> = (0..len as u64)
                    .map(|i| {
                        let t = (i * 701).wrapping_sub(90_000) + u64::from(kind == 3 && i % 3 == 1);
                        let bits = match kind {
                            0 => i * 31,
                            1 => i.wrapping_mul(0x9e3779b9) & 0xff_ff_ff,
                            2 => [0, 1 << 63, crate::kernel::STALE_BITS, 0x7ff8_1234_5678_9abc]
                                [i as usize % 4],
                            _ => i.rotate_left(29),
                        };
                        [t, bits]
                    })
                    .collect();
                let mut encoded = Vec::new();
                codec.pack(&expected, &mut encoded).unwrap();
                let mut decoded = Vec::new();
                Columns::unpack(&encoded, len, &mut scratch, |p| {
                    decoded.extend_from_slice(p)
                })
                .unwrap();
                assert_eq!(decoded, expected);
                assert!(Columns::unpack(&encoded, len + 1, &mut scratch, |_| {}).is_err());
                assert!(
                    Columns::unpack(&encoded[..encoded.len() - 1], len, &mut scratch, |_| {})
                        .is_err()
                );
            }
        }
    }
}

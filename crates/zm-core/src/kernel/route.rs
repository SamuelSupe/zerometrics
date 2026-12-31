//! Seed-zero XXH3-64 for 17..=128 byte keys. This is the same routing
//! function as xxhash_rust, including overlapping first and last stripes.
link_leaves!("route");
unsafe extern "C" {
    fn zm_route(lanes: *mut u64, last_offset: usize, keys: *const u8, constants: *const u64);
}
pub const WIDTH: usize = 32;
pub const MAX: usize = 128;

// XXH3 default mixing words in little endian, XXH64 PRIME_1,
// PRIME_MX1, and a runtime virtual-slot mask.
const MIX: [u64; 19] = [
    0xbe4b_a423_396c_feb8,
    0x1cad_21f7_2c81_017c,
    0xdb97_9083_e96d_d4de,
    0x1f67_b3b7_a4a4_4072,
    0x78e5_c0cc_4ee6_79cb,
    0x2172_ffcc_7dd0_5a82,
    0x8e24_43f7_7446_08b8,
    0x4c26_3a81_e690_35e0,
    0xcb00_c391_bb52_283c,
    0xa32e_531b_8b65_d088,
    0x4ef9_0da2_9748_6471,
    0xd8ac_dea9_46ef_1938,
    0x3f34_9ce3_3f76_faa8,
    0x1d4f_0bc7_c7bb_dcf9,
    0x3159_b4cd_4be0_518a,
    0x6473_78d9_c97e_9fc8,
    0x9e37_79b1_85eb_ca87,
    0x1656_6791_9e37_79f9,
    0,
];

pub struct Block {
    lanes: [u64; WIDTH],
    keys: [[u8; MAX]; WIDTH],
    mix: [u64; 19],
}

impl Block {
    pub fn new(mask: u64) -> Self {
        let mut mix = MIX;
        mix[18] = mask;
        Self {
            lanes: [0; WIDTH],
            keys: [[0; MAX]; WIDTH],
            mix,
        }
    }

    pub fn push(&mut self, i: usize, write: impl FnOnce(&mut [u8; MAX]) -> usize) {
        let row = &mut self.keys[i];
        let n = write(row);
        // Stage only the suffix read by XXH3. No untrusted offsets
        // cross the leaf ABI. All load addresses are constant within a row.
        assert!((17..=MAX).contains(&n));
        let half = n.div_ceil(32) * 16;
        if n != MAX {
            row.copy_within(n - half..n, MAX - half);
        }
        self.lanes[i] = n as u64;
    }

    pub fn finish(&mut self, n: usize) -> &[u64] {
        assert!((1..=WIDTH).contains(&n));
        called!(ROUTE);
        // SAFETY: the last row offset is a multiple of 128 in 0..=3968.
        // Lanes, keys and mixing words occupy disjoint initialized buffers
        // of 256, 4096 and 152 bytes. The leaf updates one u64 per row.
        unsafe {
            zm_route(
                self.lanes.as_mut_ptr(),
                (n - 1) * MAX,
                self.keys.as_ptr().cast(),
                self.mix.as_ptr(),
            );
        }
        &self.lanes[..n]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_routes_match_the_complete_reference_hash_before_masking() {
        let mut seed = 0xa1e0_d201_7e11_8631_u64;
        for mask in [u64::MAX, 4095, 255, 63, 1, 0] {
            let mut block = Block::new(mask);
            let mut expected = [0; WIDTH];
            for width in 1..=WIDTH {
                for (i, hash) in expected[..width].iter_mut().enumerate() {
                    let n = 17 + (width * (width - 1) / 2 + i) % 112;
                    block.push(i, |row| {
                        for c in &mut row[..n] {
                            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                            *c = (seed >> 56) as u8;
                        }
                        *hash = xxhash_rust::xxh3::xxh3_64(&row[..n]) & mask;
                        n
                    });
                }
                assert_eq!(block.finish(width), &expected[..width]);
            }
        }
    }
}

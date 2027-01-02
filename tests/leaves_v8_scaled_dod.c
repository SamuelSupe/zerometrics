// Dual-arch guard-page and 0-ULP IEEE-754 parity host for SCALED_DOD zerolang leaves.
#include <assert.h>
#include <float.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_scaled_dod_check\nzm_scaled_dod_check:\n.incbin \"scaled_dod_check.bin\"\n"
    ".balign 32\n.globl zm_scaled_dod_reconstruct\nzm_scaled_dod_reconstruct:\n.incbin \"scaled_dod_reconstruct.bin\"\n"
    ".popsection\n"
);

extern size_t zm_scaled_dod_check(
    const uint64_t *words,
    size_t bytes,
    const double *scale_ptr,
    int64_t *out_scaled
);
extern void zm_scaled_dod_reconstruct(
    const int64_t *deltas,
    size_t bytes,
    int64_t *state,
    const double *scale_ptr,
    uint64_t order2,
    uint64_t *out_words
);

static const double POW10[10] = {
    1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9
};
static const double MAX_SCALED = 4503599627370495.0; // (1LL << 52) - 1
static const uint64_t NEG_ZERO_BITS = 0x8000000000000000ULL;
static const uint64_t EXP_INF_MASK = 0x7ff0000000000000ULL;
static const uint64_t STALE_NAN_BITS = 0x7ff0000000000002ULL;

static uint64_t rng_s = 0x243f6a8885a308d3ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static inline uint64_t f2u(double d) {
    uint64_t u;
    memcpy(&u, &d, 8);
    return u;
}

static inline double u2f(uint64_t u) {
    double d;
    memcpy(&d, &u, 8);
    return d;
}

// Exact port of Rust crates/zm-storage/src/storage/codec.rs::scale_word.
static int ref_scale_word(uint64_t bits, size_t k, int64_t *out_si) {
    if (bits == NEG_ZERO_BITS || (bits & EXP_INF_MASK) == EXP_INF_MASK) {
        return 0;
    }
    double p = POW10[k];
    double s = round(u2f(bits) * p);
    if (!isfinite(s) || fabs(s) > MAX_SCALED) {
        return 0;
    }
    int64_t si = (int64_t)s;
    if (f2u((double)si / p) != bits) {
        return 0;
    }
    *out_si = si;
    return 1;
}

static void ref_reconstruct(
    const int64_t *deltas,
    size_t n,
    int64_t *state,
    double scale,
    uint64_t order2,
    uint64_t *out_words
) {
    int64_t acc = state[0];
    int64_t delta = state[1];
    if (order2 != 0) {
        for (size_t i = 0; i < n; i++) {
            delta = (int64_t)((uint64_t)delta + (uint64_t)deltas[i]);
            acc = (int64_t)((uint64_t)acc + (uint64_t)delta);
            out_words[i] = f2u((double)acc / scale);
        }
        state[0] = acc;
        state[1] = delta;
    } else {
        for (size_t i = 0; i < n; i++) {
            acc = (int64_t)((uint64_t)acc + (uint64_t)deltas[i]);
            out_words[i] = f2u((double)acc / scale);
        }
        state[0] = acc;
    }
}

static void check_single_word_parity(uint64_t bits, size_t k, int expected_ok, int64_t expected_si) {
    uint64_t w[4] = {0, 0, 0, 0};
    int64_t out[4];
    double sp[2] = {POW10[k], MAX_SCALED};
    for (int lane = 0; lane < 4; lane++) {
        for (int j = 0; j < 4; j++) w[j] = f2u(0.0);
        w[lane] = bits;
        memset(out, 0x5a, sizeof(out));
        size_t got = zm_scaled_dod_check(w, 32, sp, out);
        if (expected_ok) {
            assert(got == 32);
            assert(out[lane] == expected_si);
            for (int j = 0; j < 4; j++) {
                if (j != lane) assert(out[j] == 0);
            }
        } else {
            assert(got == 0);
            // Output must remain untouched when the chunk fails.
            unsigned char check_buf[32];
            memset(check_buf, 0x5a, sizeof(check_buf));
            assert(memcmp(out, check_buf, 32) == 0);
        }
    }
}

static void test_scaled_dod_check_edges_and_parity(void) {
    // 1. Mandatory reject/accept edge values across ALL POW10[0..10].
    static const uint64_t must_reject_all_k[] = {
        0x8000000000000000ULL, // -0.0
        0x7ff0000000000000ULL, // +Inf
        0xfff0000000000000ULL, // -Inf
        0x7ff8000000000000ULL, // canonical qNaN
        0xfff8000000000000ULL, // negative qNaN
        0x7ff0000000000001ULL, // sNaN
        0x7ff0000000000002ULL, // Prometheus StaleNaN
        0x7ff80000deadbeefULL, // payload NaN
        0x0000000000000001ULL, // smallest +subnormal
        0x8000000000000001ULL, // smallest -subnormal
        0x000fffffffffffffULL, // largest +subnormal
        0x800fffffffffffffULL, // largest -subnormal
        0x7fefffffffffffffULL, // +DBL_MAX
        0xffefffffffffffffULL, // -DBL_MAX
        0x4330000000000000ULL, // MAX_SCALED + 1 = 2^52
        0xc330000000000000ULL, // -(MAX_SCALED + 1) = -2^52
        0x43e0000000000000ULL, // +2^63
        0xc3e0000000000000ULL, // -2^63
        0x3fdfffffffffffffULL, // 0.5 - 2^-54 (critical rounding boundary)
        0xbfdfffffffffffffULL, // -(0.5 - 2^-54)
    };
    const double non_exact_floats[] = {
        0.1 + 0.2,
        1.0 / 3.0,
        -1.0 / 3.0,
        3.14159265358979323846,
        2.71828182845904523536,
        1.41421356237309504880,
        4503599627370495.5,
        -4503599627370495.5,
    };

    for (size_t k = 0; k < 10; k++) {
        // +0.0 MUST always succeed with si = 0.
        check_single_word_parity(0x0000000000000000ULL, k, 1, 0);

        for (size_t i = 0; i < sizeof(must_reject_all_k) / sizeof(must_reject_all_k[0]); i++) {
            int64_t ref_si = 0;
            assert(ref_scale_word(must_reject_all_k[i], k, &ref_si) == 0);
            check_single_word_parity(must_reject_all_k[i], k, 0, 0);
        }
        for (size_t i = 0; i < sizeof(non_exact_floats) / sizeof(non_exact_floats[0]); i++) {
            uint64_t bits = f2u(non_exact_floats[i]);
            int64_t ref_si = 0;
            int ref_ok = ref_scale_word(bits, k, &ref_si);
            assert(ref_ok == 0);
            check_single_word_parity(bits, k, 0, 0);
        }
    }

    // Explicit MAX_SCALED & -MAX_SCALED checks for k=0 (exact integer).
    check_single_word_parity(f2u(MAX_SCALED), 0, 1, 4503599627370495LL);
    check_single_word_parity(f2u(-MAX_SCALED), 0, 1, -4503599627370495LL);
    check_single_word_parity(f2u(MAX_SCALED + 1.0), 0, 0, 0);
    check_single_word_parity(f2u(-(MAX_SCALED + 1.0)), 0, 0, 0);

    // 2. Exhaustive 15,000+ parity test vs Rust scale_word across POW10[0..10],
    //    including [2^51, 2^52) half-ULP boundary values, +/-1 ULP perturbations,
    //    random 1..9 digit decimals, and random raw bit patterns.
    size_t total_checked = 0;
    for (size_t k = 0; k < 10; k++) {
        // High-range half-ULP boundary sweep: [2^51, 2^51 + 200] and [2^52 - 200, 2^52 + 4].
        int64_t bases[4] = {
            (1LL << 51) - 5,
            (1LL << 52) - 200,
            -((1LL << 51) - 5),
            -((1LL << 52) - 200)
        };
        for (int b = 0; b < 4; b++) {
            for (int d = 0; d < 205; d++) {
                int64_t si = (b < 2) ? (bases[b] + d) : (bases[b] - d);
                uint64_t center = f2u((double)si / POW10[k]);
                for (int64_t du = -1; du <= 1; du++) {
                    uint64_t bits = center + (uint64_t)du;
                    int64_t ref_si = 0;
                    int ref_ok = ref_scale_word(bits, k, &ref_si);
                    check_single_word_parity(bits, k, ref_ok, ref_si);
                    total_checked++;
                }
            }
        }
        // Random exact decimals + random perturbed floats (1000 per k -> 10,000 more).
        uint64_t batch_words[512];
        int64_t batch_ref[512], batch_got[512];
        double sp[2] = {POW10[k], MAX_SCALED};
        for (int round_i = 0; round_i < 2; round_i++) {
            for (size_t i = 0; i < 512; i++) {
                int64_t mag = (int64_t)(next_u64() & ((1ULL << 46) - 1));
                int64_t si = (next_u64() & 1) ? -mag : mag;
                uint64_t bits = f2u((double)si / POW10[k]);
                int64_t ref_si = 0;
                // Ensure every batch element is genuinely accepted by Rust scale_word.
                if (!ref_scale_word(bits, k, &ref_si)) {
                    si = (int64_t)(i * 17) - 4000;
                    bits = f2u((double)si / POW10[k]);
                    assert(ref_scale_word(bits, k, &ref_si));
                }
                batch_words[i] = bits;
                batch_ref[i] = ref_si;
            }
            memset(batch_got, 0xaa, sizeof(batch_got));
            size_t got = zm_scaled_dod_check(batch_words, 512 * 8, sp, batch_got);
            assert(got == 512 * 8);
            assert(memcmp(batch_ref, batch_got, 512 * 8) == 0);
            total_checked += 512;
        }
    }
    assert(total_checked > 15000);
}

static void test_scaled_dod_check_guard_pages_and_early_exit(void) {
    struct guarded g_in = guard_page();
    struct guarded g_out = guard_page();
    struct guarded g_sc = guard_page();
    size_t page_sz = (size_t)(g_in.end - g_in.begin);

    // 1. Exact early-exit offset at EVERY position 0..31 inside a 32-element buffer (tests both 8-wide -> 4-wide fallback and 4-wide tail).
    for (size_t k_idx = 0; k_idx < 2; k_idx++) {
        size_t k = (k_idx == 0) ? 0 : 3; // tests both scale==1.0 fast path and general path!
        double sp[2] = {POW10[k], MAX_SCALED};
        uint64_t words[36];
        int64_t expected[36];
        for (size_t i = 0; i < 36; i++) {
            int64_t si = (int64_t)(i * 123 - 1500);
            words[i] = f2u((double)si / POW10[k]);
            assert(ref_scale_word(words[i], k, &expected[i]));
        }
        for (size_t bad_pos = 0; bad_pos < 36; bad_pos++) {
            uint64_t saved = words[bad_pos];
            // Rotate across different failure types: -0.0, StaleNaN, +Inf, MAX_SCALED+1, 1/3.
            if (bad_pos % 5 == 0) words[bad_pos] = NEG_ZERO_BITS;
            else if (bad_pos % 5 == 1) words[bad_pos] = STALE_NAN_BITS;
            else if (bad_pos % 5 == 2) words[bad_pos] = 0x7ff0000000000000ULL;
            else if (bad_pos % 5 == 3) words[bad_pos] = f2u(MAX_SCALED + 1.0);
            else words[bad_pos] = f2u(1.0 / 3.0);

            int64_t out[36];
            memset(out, 0x55, sizeof(out));
            size_t got = zm_scaled_dod_check(words, 36 * 8, sp, out);
            size_t expected_ret = (bad_pos & ~3ULL) * 8;
            assert(got == expected_ret);
            if (expected_ret > 0) {
                assert(memcmp(out, expected, expected_ret) == 0);
            }
            // Verify bytes at/after expected_ret were NEVER modified.
            unsigned char sentinel[36 * 8];
            memset(sentinel, 0x55, sizeof(sentinel));
            assert(memcmp((unsigned char *)out + expected_ret, sentinel, sizeof(out) - expected_ret) == 0);

            words[bad_pos] = saved;
        }
    }

    // 2. Guard pages (right-edge, left-edge, unaligned +1/+3/+7) across lengths 0..4096 bytes.
    static const size_t byte_lens[] = {
        0, 1, 7, 8, 15, 16, 24, 31, 32, 33, 39, 40, 48, 63, 64, 65, 95, 96,
        127, 128, 255, 256, 512, 1024, 2048, 4064, 4095, 4096
    };
    uint64_t src_buf[512];
    int64_t exp_buf[512];
    for (size_t k_idx = 0; k_idx < 2; k_idx++) {
        size_t k = (k_idx == 0) ? 0 : 4;
        double sp[2] = {POW10[k], MAX_SCALED};
        for (size_t i = 0; i < 512; i++) {
            int64_t si = (int64_t)(i * 31 - 5000);
            src_buf[i] = f2u((double)si / POW10[k]);
            assert(ref_scale_word(src_buf[i], k, &exp_buf[i]));
        }
        for (size_t li = 0; li < sizeof(byte_lens) / sizeof(byte_lens[0]); li++) {
            size_t nb = byte_lens[li];
            size_t proc = nb & ~31ULL;
            size_t shifts[] = {0, 0, 1, 3, 7};
            for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                size_t sh = shifts[si];
                if (si > 0 && (nb + sh > page_sz || 16 + sh > page_sz)) continue;
                unsigned char *pin = (si == 0) ? (g_in.end - nb) : (g_in.begin + sh);
                unsigned char *pout = (si == 0) ? (g_out.end - nb) : (g_out.begin + sh);
                unsigned char *psc = (si == 0) ? (g_sc.end - 16) : (g_sc.begin + sh);
                if (nb > 0) {
                    memcpy(pin, src_buf, nb);
                    memset(pout, 0x77, nb);
                }
                memcpy(psc, sp, 16);
                size_t got = zm_scaled_dod_check((const uint64_t *)pin, nb, (const double *)psc, (int64_t *)pout);
                assert(got == proc);
                if (proc > 0) {
                    assert(memcmp(pout, exp_buf, proc) == 0);
                }
                // Trailing bytes [proc, nb) must not be modified.
                for (size_t b = proc; b < nb; b++) {
                    assert(pout[b] == 0x77);
                }
            }
        }
    }

    release_page(g_in);
    release_page(g_out);
    release_page(g_sc);
}

static void test_scaled_dod_reconstruct(void) {
    struct guarded g_in = guard_page();
    struct guarded g_out = guard_page();
    struct guarded g_st = guard_page();
    struct guarded g_sc = guard_page();
    size_t page_sz = (size_t)(g_in.end - g_in.begin);

    // 1. Guard pages, unaligned shifts, order2 in {0, 1}, POW10[0..10], and wrapping overflow!
    static const size_t byte_lens[] = {
        0, 1, 7, 8, 16, 24, 31, 32, 33, 47, 63, 64, 95, 96, 128, 256, 512, 1024, 4064, 4095, 4096
    };
    int64_t deltas[512];
    uint64_t exp_words[512];

    for (size_t k = 0; k < 10; k++) {
        for (uint64_t order2 = 0; order2 <= 1; order2++) {
            for (int mode = 0; mode < 3; mode++) {
                int64_t init_state[2];
                if (mode == 0) {
                    // Normal mixed positive/negative deltas.
                    init_state[0] = -123456789LL;
                    init_state[1] = 42LL;
                    for (size_t i = 0; i < 512; i++) {
                        deltas[i] = (int64_t)(next_u64() % 20001ULL) - 10000LL;
                    }
                } else if (mode == 1) {
                    // Wrapping 64-bit overflow torture test!
                    init_state[0] = INT64_MAX - 5;
                    init_state[1] = INT64_MAX - 2;
                    for (size_t i = 0; i < 512; i++) {
                        if (i % 4 == 0) deltas[i] = INT64_MAX;
                        else if (i % 4 == 1) deltas[i] = INT64_MIN;
                        else if (i % 4 == 2) deltas[i] = 17;
                        else deltas[i] = -19;
                    }
                } else {
                    // Full 64-bit random deltas (arbitrary wrapping on every step!).
                    init_state[0] = (int64_t)next_u64();
                    init_state[1] = (int64_t)next_u64();
                    for (size_t i = 0; i < 512; i++) {
                        deltas[i] = (int64_t)next_u64();
                    }
                }

                // Sweep lengths on k=0 and k=2, spot-check key lengths on all other k to stay fast.
                for (size_t li = 0; li < sizeof(byte_lens) / sizeof(byte_lens[0]); li++) {
                    size_t nb = byte_lens[li];
                    if (k != 0 && k != 2 && nb != 0 && nb != 31 && nb != 32 && nb != 96 && nb != 512 && nb != 4096) {
                        continue;
                    }
                    size_t proc = nb & ~31ULL;
                    size_t shifts[] = {0, 0, 1, 3, 7};
                    for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                        if (k != 0 && k != 2 && si > 1) continue;
                        size_t sh = shifts[si];
                        if (si > 0 && (nb + sh > page_sz || 16 + sh > page_sz)) continue;
                        unsigned char *pin = (si == 0) ? (g_in.end - nb) : (g_in.begin + sh);
                        unsigned char *pout = (si == 0) ? (g_out.end - nb) : (g_out.begin + sh);
                        unsigned char *pst = (si == 0) ? (g_st.end - 16) : (g_st.begin + sh);
                        unsigned char *psc = (si == 0) ? (g_sc.end - 8) : (g_sc.begin + sh);

                        if (nb > 0) {
                            memcpy(pin, deltas, nb);
                            memset(pout, 0x66, nb);
                        }
                        int64_t st_ref[2] = {init_state[0], init_state[1]};
                        int64_t st_got[2] = {init_state[0], init_state[1]};
                        memcpy(pst, st_got, 16);
                        memcpy(psc, &POW10[k], 8);

                        ref_reconstruct(deltas, proc / 8, st_ref, POW10[k], order2, exp_words);
                        zm_scaled_dod_reconstruct(
                            (const int64_t *)pin, nb, (int64_t *)pst,
                            (const double *)psc, order2, (uint64_t *)pout
                        );
                        memcpy(st_got, pst, 16);
                        assert(st_got[0] == st_ref[0]);
                        assert(st_got[1] == st_ref[1]); // Also verifies state[1] untouched when order2==0 or proc==0!
                        if (proc > 0) {
                            assert(memcmp(pout, exp_words, proc) == 0);
                        }
                        for (size_t b = proc; b < nb; b++) {
                            assert(pout[b] == 0x66);
                        }
                    }
                }
            }
        }
    }

    // 2. Multi-chunk streaming continuity across irregular chunk sizes + full encode->decode 0-ULP round-trip!
    static int64_t stream_deltas[1024];
    static uint64_t stream_ref[1024], stream_got[1024];
    static int64_t checked_si[1024];
    static const size_t chunk_plan[] = {4, 8, 12, 4, 32, 64, 16, 128, 256, 500}; // sums to 1024!

    for (size_t k = 0; k < 10; k++) {
        double sp[2] = {POW10[k], MAX_SCALED};
        for (uint64_t order2 = 0; order2 <= 1; order2++) {
            int64_t st_ref[2] = {500000, -13};
            int64_t st_zl[2] = {500000, -13};
            for (size_t i = 0; i < 1024; i++) {
                stream_deltas[i] = (int64_t)((i * 37) % 101) - 50;
            }
            ref_reconstruct(stream_deltas, 1024, st_ref, POW10[k], order2, stream_ref);

            size_t pos = 0;
            for (size_t ci = 0; ci < sizeof(chunk_plan) / sizeof(chunk_plan[0]); ci++) {
                size_t c = chunk_plan[ci];
                zm_scaled_dod_reconstruct(
                    stream_deltas + pos, c * 8, st_zl, &POW10[k], order2, stream_got + pos
                );
                pos += c;
            }
            assert(pos == 1024);
            assert(st_zl[0] == st_ref[0] && st_zl[1] == st_ref[1]);
            assert(memcmp(stream_ref, stream_got, 1024 * 8) == 0);

            // Round-trip: feed reconstructed words back through zm_scaled_dod_check and verify exact scaled ints!
            for (size_t off = 0; off < 1024; off += 512) {
                size_t ok_bytes = zm_scaled_dod_check(stream_got + off, 512 * 8, sp, checked_si + off);
                assert(ok_bytes == 512 * 8);
            }
            // Re-derive deltas from checked_si and reconstruct again -> 0-ULP identical!
            int64_t acc = 500000, d = -13;
            for (size_t i = 0; i < 1024; i++) {
                if (order2) {
                    d = (int64_t)((uint64_t)d + (uint64_t)stream_deltas[i]);
                    acc = (int64_t)((uint64_t)acc + (uint64_t)d);
                } else {
                    acc = (int64_t)((uint64_t)acc + (uint64_t)stream_deltas[i]);
                }
                assert(checked_si[i] == acc);
            }
        }
    }

    release_page(g_in);
    release_page(g_out);
    release_page(g_st);
    release_page(g_sc);
}

int main(void) {
    test_scaled_dod_check_edges_and_parity();
    test_scaled_dod_check_guard_pages_and_early_exit();
    test_scaled_dod_reconstruct();
    printf("all 2 v8 scaled_dod leaves verified (0-ULP + guard-page + edge-exact)\n");
    return 0;
}

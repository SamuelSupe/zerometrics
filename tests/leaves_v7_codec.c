// Dual-arch guard-page and edge-case verification host for 0.7.0 codec zerolang leaves.
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_ts_delta_decode\nzm_ts_delta_decode:\n.incbin \"ts_delta_decode.bin\"\n"
    ".balign 32\n.globl zm_sample_ts_delta\nzm_sample_ts_delta:\n.incbin \"sample_ts_delta.bin\"\n"
    ".popsection\n"
);

extern int64_t zm_ts_delta_decode(
    const uint8_t *src,
    size_t src_safe_end,
    const int64_t *init_ts,
    size_t out_bytes,
    int64_t *dst
);
extern size_t zm_sample_ts_delta(const void *samples, size_t bytes, uint8_t *dst);

static uint64_t rng_s = 0x9e3779b97f4a7c15ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static size_t ref_varint(uint64_t v, uint8_t *out) {
    size_t n = 0;
    while (v >= 0x80) {
        out[n++] = (uint8_t)((v & 0x7f) | 0x80);
        v >>= 7;
    }
    out[n++] = (uint8_t)v;
    return n;
}

typedef struct {
    int64_t ts;
    uint64_t bits;
    const uint8_t *ptr;
    size_t len;
} SampleRef32;

static void test_ts_delta_decode(void) {
    struct guarded g_src = guard_page();
    struct guarded g_dst = guard_page();
    struct guarded g_init = guard_page();
    size_t page_sz = (size_t)(g_src.end - g_src.begin);
    uint8_t enc[2600];
    int64_t expected[256];
    static const uint64_t mixed_d[] = {
        1, 127, 128, 255, 1000, 15000, 16383, 16384, 30000, 60000, 2097151, 2097152,
        268435455ULL, 268435456ULL, (1ULL << 35) - 1, 1ULL << 35, (1ULL << 42) - 1,
        1ULL << 49, 1ULL << 56
    };
    size_t counts[] = {0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 127, 128, 255, 256};

    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        for (int mode = 0; mode < 6; mode++) {
            int64_t init = (mode == 4) ? -1000000000000LL : 1700000000000LL;
            if (mode == 5) init = INT64_MAX - 0x10000000LL; // triggers slow exact scalar path
            int64_t cur = init;
            size_t epos = 0;
            for (size_t i = 0; i < n; i++) {
                uint64_t d;
                if (mode == 0) d = 1 + (i % 127);
                else if (mode == 1) d = 14500 + (i * 37) % 1000;
                else if (mode == 2) d = 55000 + (i * 997) % 10000;
                else if (mode == 3) d = mixed_d[i % (sizeof(mixed_d) / sizeof(mixed_d[0]))];
                else if (mode == 4) d = (i % 3 == 0) ? (1 + i % 127) : (i % 3 == 1 ? 15000 : 60000);
                else d = 15000;
                cur = (int64_t)((uint64_t)cur + d);
                expected[i] = cur;
                epos += ref_varint(d, enc + epos);
            }
            memset(enc + epos, 0x7f, 16);
            size_t span_src = epos + 16;
            assert(span_src <= page_sz);
            // Test right-edge guard page, left-edge guard page, and unaligned (+1, +3, +7).
            size_t shifts[] = {0, 0, 1, 3, 7};
            for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                size_t sh = shifts[si];
                if (si > 0 && (span_src + sh > page_sz || 2048 + sh > page_sz)) continue;
                uint8_t *psrc = (si == 0) ? (g_src.end - span_src) : (g_src.begin + sh);
                uint8_t *pdst = (si == 0) ? (g_dst.end - 2048) : (g_dst.begin + sh);
                uint8_t *pinit = (si == 0) ? (g_init.end - 8) : (g_init.begin + sh);
                memcpy(psrc, enc, span_src);
                memcpy(pinit, &init, 8);
                memset(pdst, 0x55, 2048);
                // Also test non-multiple-of-8 out_bytes truncation on si==2.
                size_t ob = n * 8 + ((si == 2 && n < 256) ? 5 : 0);
                int64_t packed = zm_ts_delta_decode(psrc, epos, (const int64_t *)pinit, ob, (int64_t *)pdst);
                assert(packed >= 0);
                size_t consumed = (size_t)((uint64_t)packed >> 32);
                size_t written = (size_t)((uint64_t)packed & 0xffffffffu);
                assert(written == n * 8);
                assert(consumed == epos);
                if (n > 0) assert(memcmp(pdst, expected, n * 8) == 0);
                // Ensure bytes after written were never clobbered.
                if (n * 8 < 2048) assert(pdst[n * 8] == 0x55);
            }
        }
    }

    // Edge cases:
    // 1. delta == 0 (1-byte 0x00 and non-canonical 2-byte [0x80, 0x00]) inside 8-elem SIMD block
    uint8_t bad[64];
    int64_t init = 1000;
    int64_t out[16];
    memset(bad, 0x01, sizeof(bad));
    bad[5] = 0x00;
    assert(zm_ts_delta_decode(bad, 16, &init, 16 * 8, out) == -1);
    for (int i = 0; i < 16; i++) { bad[2 * i] = 0x81; bad[2 * i + 1] = 0x01; }
    bad[6] = 0x80; bad[7] = 0x00;
    assert(zm_ts_delta_decode(bad, 32, &init, 16 * 8, out) == -1);

    // 2. Non-canonical 2-byte positive delta [0x81, 0x00] (value = 1) must succeed
    bad[6] = 0x81; bad[7] = 0x00;
    int64_t okp = zm_ts_delta_decode(bad, 32, &init, 16 * 8, out);
    assert(okp >= 0 && ((uint64_t)okp >> 32) == 32 && ((uint64_t)okp & 0xffffffffu) == 128);
    assert(out[3] == out[2] + 1);

    // 3. Partial 2-byte run (4x 2B followed by 3B varint) transitions cleanly without stall
    for (int i = 0; i < 4; i++) { bad[2 * i] = 0x81; bad[2 * i + 1] = 0x01; }
    bad[8] = 0x80; bad[9] = 0x80; bad[10] = 0x01; // 16384
    for (int i = 0; i < 3; i++) { bad[11 + 2 * i] = 0x82; bad[11 + 2 * i + 1] = 0x01; }
    memset(bad + 17, 0x01, 20);
    int64_t p_trans = zm_ts_delta_decode(bad, 17, &init, 8 * 8, out);
    assert(p_trans >= 0 && ((uint64_t)p_trans >> 32) == 17 && ((uint64_t)p_trans & 0xffffffffu) == 64);
    assert(out[4] == out[3] + 16384);

    // 4. Signed overflow near INT64_MAX must return -1
    int64_t near_max = INT64_MAX - 10;
    for (int i = 0; i < 16; i++) { bad[2 * i] = 0x82; bad[2 * i + 1] = 0x01; }
    assert(zm_ts_delta_decode(bad, 32, &near_max, 16 * 8, out) == -1);
    bad[0] = 10;
    int64_t p_max = zm_ts_delta_decode(bad, 1, &near_max, 8, out);
    assert(p_max >= 0 && out[0] == INT64_MAX);

    // 5. Exact wrap semantics matching Rust: INT64_MIN.wrapping_add(UINT64_MAX as i64) == INT64_MAX > INT64_MIN
    int64_t min_ts = INT64_MIN;
    memset(bad, 0xff, 9);
    bad[9] = 0x01;
    memset(bad + 10, 0, 20);
    int64_t p_wrap = zm_ts_delta_decode(bad, 10, &min_ts, 8, out);
    assert(p_wrap >= 0 && ((uint64_t)p_wrap >> 32) == 10 && out[0] == INT64_MAX);

    // 6. 10-byte varint overflow (b9 == 2 and b9 == 0x80) must return -1
    bad[9] = 0x02;
    assert(zm_ts_delta_decode(bad, 10, &min_ts, 8, out) == -1);
    bad[9] = 0x80;
    assert(zm_ts_delta_decode(bad, 10, &min_ts, 8, out) == -1);

    // 7. Scalar jump into INT64_MAX danger zone followed by 2B varints must still catch overflow
    int64_t jump_init = 0;
    size_t jpos = ref_varint((uint64_t)(INT64_MAX - 100), bad);
    for (int i = 0; i < 8; i++) jpos += ref_varint(15000, bad + jpos);
    memset(bad + jpos, 0x01, 16);
    assert(zm_ts_delta_decode(bad, jpos, &jump_init, 9 * 8, out) == -1);

    release_page(g_src);
    release_page(g_dst);
    release_page(g_init);
}

static void test_sample_ts_delta(void) {
    struct guarded g_in = guard_page();
    struct guarded g_out = guard_page();
    size_t page_sz = (size_t)(g_in.end - g_in.begin);
    SampleRef32 samples[128];
    uint8_t ref[1296];
    static const uint64_t ds[] = {
        0, 1, 127, 128, 15000, 16383, 16384, 30000, 60000, 2097151, 2097152,
        268435455ULL, 1ULL << 40, 1ULL << 62, 0xffffffffffffffffULL
    };
    size_t counts[] = {0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17, 31, 32, 63, 64, 124, 125, 126, 127};

    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        for (int mode = 0; mode < 6; mode++) {
            samples[0].ts = (mode == 5) ? INT64_MIN : 1700000000000LL;
            samples[0].bits = 0x7ff0000000000002ULL;
            samples[0].ptr = (const uint8_t *)(uintptr_t)0xdeadbeefULL;
            samples[0].len = 12345;
            size_t ref_len = 0;
            for (size_t i = 0; i < n; i++) {
                uint64_t d;
                if (mode == 0) d = i % 128;
                else if (mode == 1) d = 14500 + (i * 53) % 1000;
                else if (mode == 2) d = 55000 + (i * 997) % 10000;
                else if (mode == 3) d = ds[i % (sizeof(ds) / sizeof(ds[0]))];
                else if (mode == 4) d = (i == n / 2) ? 100000000ULL : 15000;
                else d = 0xffffffffffffffffULL; // max 10-byte varint on every single step!
                samples[i + 1].ts = (int64_t)((uint64_t)samples[i].ts + d);
                samples[i + 1].bits = next_u64();
                samples[i + 1].ptr = (const uint8_t *)(uintptr_t)0xbadc0deULL;
                samples[i + 1].len = 99999;
                ref_len += ref_varint(d, ref + ref_len);
            }
            size_t span_in = (n + 1) * 32;
            assert(span_in <= page_sz);
            size_t shifts[] = {0, 0, 1, 3, 7};
            for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                size_t sh = shifts[si];
                if (si > 0 && (span_in + sh > page_sz || 1296 + sh > page_sz)) continue;
                uint8_t *pin = (si == 0) ? (g_in.end - span_in) : (g_in.begin + sh);
                uint8_t *pout = (si == 0) ? (g_out.end - 1296) : (g_out.begin + sh);
                memcpy(pin, samples, span_in);
                memset(pout, 0xbb, 1296);
                // Also test non-multiple-of-32 byte truncation on si==2.
                size_t nb = n * 32 + ((si == 2 && n < 127) ? 19 : 0);
                size_t got = zm_sample_ts_delta(pin, nb, pout);
                assert(got == ref_len);
                assert(memcmp(pout, ref, ref_len) == 0);
            }
        }
    }
    release_page(g_in);
    release_page(g_out);
}

int main(void) {
    assert(sizeof(SampleRef32) == 32);
    test_ts_delta_decode();
    test_sample_ts_delta();
    printf("all 2 v7 codec leaves verified (guard-page + edge-exact)\n");
    return 0;
}

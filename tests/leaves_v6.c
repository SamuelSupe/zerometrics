// Dual-arch verification host for the 0.6.0 zerolang leaves.
#include <assert.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_kahan_sum\nzm_kahan_sum:\n.incbin \"kahan_sum.bin\"\n"
    ".balign 32\n.globl zm_linear_regression\nzm_linear_regression:\n.incbin \"linear_regression.bin\"\n"
    ".balign 32\n.globl zm_hist_decreased\nzm_hist_decreased:\n.incbin \"hist_decreased.bin\"\n"
    ".balign 32\n.globl zm_rw_v2_samples\nzm_rw_v2_samples:\n.incbin \"rw_v2_samples.bin\"\n"
    ".balign 32\n.globl zm_bucket_deltas\nzm_bucket_deltas:\n.incbin \"bucket_deltas.bin\"\n"
    ".balign 32\n.globl zm_xor_delta_decode\nzm_xor_delta_decode:\n.incbin \"xor_delta_decode.bin\"\n"
    ".balign 32\n.globl zm_ts_delta_encode\nzm_ts_delta_encode:\n.incbin \"ts_delta_encode.bin\"\n"
    ".balign 32\n.globl zm_json_safe\nzm_json_safe:\n.incbin \"json_safe.bin\"\n"
    ".popsection\n"
);

typedef struct {
    int64_t ts;
    double val;
    int64_t st;
} Point24;

extern void zm_kahan_sum(const Point24 *p0, const Point24 *p1, const Point24 *p2, const Point24 *p3, size_t limit, double *state);
extern void zm_linear_regression(const Point24 *pts, size_t limit, const int64_t *t0, double *state);
extern uint64_t zm_hist_decreased(const double *prev, const double *cur, size_t bytes);
extern uint64_t zm_rw_v2_samples(const uint8_t *wire, void *rows, uint8_t *arena, const uint64_t *meta);
extern uint64_t zm_bucket_deltas(const uint64_t *counts, size_t bytes, int64_t *out, const uint64_t *init_last);
extern int64_t zm_xor_delta_decode(const uint8_t *src, size_t src_safe_end, const uint64_t *init_bits, size_t out_bytes, uint64_t *dst);
extern size_t zm_ts_delta_encode(const int64_t *ts, size_t bytes, uint8_t *dst);
extern uint64_t zm_json_safe(const uint8_t *bytes, size_t len);

static uint64_t rng_s = 0x9e3779b97f4a7c15ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13; x ^= x >> 7; x ^= x << 17;
    rng_s = x;
    return x;
}

static void neumaier(double *s, double *c, double v) {
    double t = *s + v;
    if (fabs(*s) >= fabs(v)) *c += (*s - t) + v;
    else *c += (v - t) + *s;
    *s = t;
}

static void encode_var6(uint8_t *p, uint64_t v) {
    for (int i = 0; i < 5; i++) { p[i] = (uint8_t)((v & 0x7f) | 0x80); v >>= 7; }
    p[5] = (uint8_t)(v & 0x7f);
}

int main(void) {
    // 1. 0-ULP bit-exact 4-series kahan_sum over Point24
    Point24 series[4][128];
    int64_t t0 = 1700000000000LL;
    for (int k = 0; k < 4; k++) {
        for (int i = 0; i < 128; i++) {
            series[k][i].ts = t0 + (int64_t)i * 15000 + (int64_t)(next_u64() % 100);
            series[k][i].val = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3 + (i % 7 == 0 ? 1e9 : 0.0);
            series[k][i].st = 0;
        }
    }
    double kst[8] = {series[0][0].val, series[1][0].val, series[2][0].val, series[3][0].val, 0, 0, 0, 0};
    zm_kahan_sum(&series[0][1], &series[1][1], &series[2][1], &series[3][1], 126 * 24 + 1, kst);
    for (int k = 0; k < 4; k++) {
        double rs = series[k][0].val, rc = 0.0;
        for (int i = 1; i < 128; i++) neumaier(&rs, &rc, series[k][i].val);
        assert(memcmp(&kst[k], &rs, 8) == 0);
        assert(memcmp(&kst[4 + k], &rc, 8) == 0);
    }

    // 2. 0-ULP bit-exact linear_regression over Point24
    double lr[8] = {0};
    zm_linear_regression(series[0], 127 * 24 + 1, &t0, lr);
    double sx = 0, cx = 0, sy = 0, cy = 0, sxy = 0, cxy = 0, sx2 = 0, cx2 = 0;
    for (int i = 0; i < 128; i++) {
        double x = (double)(series[0][i].ts - t0) / 1000.0, y = series[0][i].val;
        neumaier(&sx, &cx, x); neumaier(&sy, &cy, y);
        neumaier(&sxy, &cxy, x * y); neumaier(&sx2, &cx2, x * x);
    }
    assert(memcmp(&lr[0], &sx, 8) == 0 && memcmp(&lr[2], &cx, 8) == 0);
    assert(memcmp(&lr[1], &sy, 8) == 0 && memcmp(&lr[3], &cy, 8) == 0);
    assert(memcmp(&lr[4], &sxy, 8) == 0 && memcmp(&lr[6], &cxy, 8) == 0);
    assert(memcmp(&lr[5], &sx2, 8) == 0 && memcmp(&lr[7], &cx2, 8) == 0);

    // 3. hist_decreased
    double p[512], c[512];
    for (int i = 0; i < 512; i++) { p[i] = (double)i; c[i] = (double)i + 0.5; }
    assert(zm_hist_decreased(p, c, sizeof(p)) == 0);
    c[413] = p[413] - 1e-9;
    assert(zm_hist_decreased(p, c, sizeof(p)) == 1);
    c[413] = NAN;
    assert(zm_hist_decreased(p, c, sizeof(p)) == 0);

    // 4. rw_v2_samples
    uint8_t wire[200], rows[320], arena[104];
    uint64_t ets[8], est[8], ebits[8];
    for (int i = 0; i < 8; i++) {
        uint8_t *s = wire + i * 25;
        s[0] = 18; s[1] = 23; s[2] = 9;
        ebits[i] = next_u64();
        memcpy(s + 3, &ebits[i], 8);
        s[11] = 16;
        ets[i] = 1700000000000ULL + (uint64_t)i * 15000;
        encode_var6(s + 12, ets[i]);
        s[18] = 24;
        est[i] = 1699990000000ULL + (uint64_t)i * 500;
        encode_var6(s + 19, est[i]);
    }
    uint64_t meta[3] = {0x1122334455667788ULL, 0x0000002000000010ULL, 512};
    assert(zm_rw_v2_samples(wire, rows, arena, meta) == 0);
    for (int i = 0; i < 8; i++) {
        uint64_t h, ol, rt, rb, rns; uint32_t off, len, sub;
        memcpy(&h, rows + i * 40, 8); memcpy(&ol, rows + i * 40 + 8, 8);
        memcpy(&rt, rows + i * 40 + 16, 8); memcpy(&rb, rows + i * 40 + 24, 8);
        memcpy(&off, rows + i * 40 + 32, 4); memcpy(&len, rows + i * 40 + 36, 4);
        assert(h == meta[0] && ol == meta[1] && rt == ets[i] && rb == ebits[i]);
        assert(off == 512u + (uint32_t)(i * 13) && len == 13u);
        assert(arena[i * 13] == 0);
        memcpy(&rns, arena + i * 13 + 1, 8); memcpy(&sub, arena + i * 13 + 9, 4);
        assert(rns == est[i] * 1000000ULL && sub == 0);
    }
    wire[7 * 25 + 18] = 16;
    assert(zm_rw_v2_samples(wire, rows, arena, meta) == 1);

    // 5. bucket_deltas (8-element stride)
    uint64_t counts[256]; int64_t deltas[256];
    for (int i = 0; i < 256; i++) counts[i] = next_u64() & 0x7fffffffffffffffULL;
    uint64_t init = 7;
    assert(zm_bucket_deltas(counts, sizeof(counts), deltas, &init) == 0);
    int64_t prev = 7;
    for (int i = 0; i < 256; i++) {
        assert(deltas[i] == (int64_t)counts[i] - prev);
        prev = (int64_t)counts[i];
    }
    counts[255] = 1ULL << 63;
    assert(zm_bucket_deltas(counts, sizeof(counts), deltas, &init) == 1);

    // 6. xor_delta_decode
    uint64_t words[257], dec[256];
    words[0] = 0x4059000000000000ULL;
    for (int i = 1; i < 257; i++) words[i] = (i % 5 == 0) ? words[i - 1] : next_u64();
    uint8_t enc[2320]; memset(enc, 0, sizeof(enc));
    size_t nenc = 0;
    for (int i = 0; i < 256; i++) {
        uint64_t x = words[i] ^ words[i + 1];
        if (x == 0) enc[nenc++] = 0;
        else {
            size_t s = (size_t)__builtin_ctzll(x) / 8;
            size_t e = 8 - (size_t)__builtin_clzll(x) / 8;
            enc[nenc++] = (uint8_t)((s << 4) | (e - s));
            uint8_t raw[8]; memcpy(raw, &x, 8);
            memcpy(enc + nenc, raw + s, e - s);
            nenc += e - s;
        }
    }
    int64_t packed = zm_xor_delta_decode(enc, nenc, &words[0], 256 * 8, dec);
    assert(packed >= 0 && ((uint64_t)packed >> 32) == nenc && ((uint64_t)packed & 0xffffffffu) == 256 * 8);
    assert(memcmp(dec, words + 1, 256 * 8) == 0);
    enc[0] = 0x63;
    assert(zm_xor_delta_decode(enc, nenc, &words[0], 256 * 8, dec) == -1);

    // 7. ts_delta_encode
    int64_t its[257];
    its[0] = 1700000000000LL;
    static const uint64_t ds[] = {0, 1, 127, 128, 15000, 16383, 16384, 2097151, 2097152, 268435455ULL, 1ULL << 40, 1ULL << 62};
    for (int i = 1; i < 257; i++) its[i] = its[i - 1] + (int64_t)ds[i % 12];
    uint8_t tenc[2576], tref[2576];
    size_t nt = zm_ts_delta_encode(its, 256 * 8, tenc), nr = 0;
    for (int i = 0; i < 256; i++) {
        uint64_t v = (uint64_t)(its[i + 1] - its[i]);
        while (v >= 0x80) { tref[nr++] = (uint8_t)((v & 0x7f) | 0x80); v >>= 7; }
        tref[nr++] = (uint8_t)v;
    }
    assert(nt == nr && memcmp(tenc, tref, nt) == 0);

    // 8. json_safe (16..=4096 bytes SIMD escape check)
    uint8_t jbuf[4096];
    for (size_t len = 16; len <= 4096; len = (len < 64) ? (len + 1) : (len * 2)) {
        memset(jbuf, 'a', len);
        jbuf[0] = 0x20;
        jbuf[len - 1] = 0xff;
        jbuf[len / 2] = 0x7f;
        assert(zm_json_safe(jbuf, len) == 0);
        static const uint8_t bads[] = {0x00, 0x09, 0x0a, 0x0d, 0x1f, '"', '\\'};
        for (size_t bi = 0; bi < sizeof(bads); bi++) {
            size_t positions[3] = {0, len / 2, len - 1};
            for (int pi = 0; pi < 3; pi++) {
                uint8_t saved = jbuf[positions[pi]];
                jbuf[positions[pi]] = bads[bi];
                assert(zm_json_safe(jbuf, len) != 0);
                jbuf[positions[pi]] = saved;
            }
        }
    }

    printf("all 8 v6 leaves verified (0-ULP bit-exact)\n");
    return 0;
}

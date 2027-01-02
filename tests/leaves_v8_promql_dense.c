// Dual-arch guard-page & 0-ULP verification host for the v8 PromQL Dense SoA zerolang leaves.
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
    ".balign 32\n.globl zm_dense_extrema\nzm_dense_extrema:\n.incbin \"dense_extrema.bin\"\n"
    ".balign 32\n.globl zm_dense_binop_f64\nzm_dense_binop_f64:\n.incbin \"dense_binop_f64.bin\"\n"
    ".balign 32\n.globl zm_dense_welford\nzm_dense_welford:\n.incbin \"dense_welford.bin\"\n"
    ".popsection\n"
);

typedef struct {
    double value;
    double correction;
} Slot;

typedef struct {
    double mean;
    double c_mean;
    double m2;
    double c_m2;
} WelfordSlot;

extern void zm_dense_extrema(Slot *slots, size_t row_bytes, const double *row, uint64_t is_max);
extern void zm_dense_binop_f64(
    double *dst,
    size_t bytes,
    const double *rhs_vec,
    const double *rhs_scalar,
    uint64_t op
);
extern void zm_dense_welford(
    WelfordSlot *slots,
    size_t row_bytes,
    const double *row,
    const double *count_f64
);

static uint64_t rng_s = 0x9e3779b97f4a7c15ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static uint64_t f2u(double d) {
    uint64_t u;
    memcpy(&u, &d, 8);
    return u;
}

static double u2f(uint64_t u) {
    double d;
    memcpy(&d, &u, 8);
    return d;
}

static void neumaier_ref(double *s, double *c, double inc) {
    double t = *s + inc;
    if (isinf(t) || isinf(*s) || isinf(inc)) {
        *s = t;
        *c = 0.0;
        return;
    }
    if (fabs(*s) >= fabs(inc)) {
        *c += (*s - t) + inc;
    } else {
        *c += (inc - t) + *s;
    }
    *s = t;
}

static void welford_push_ref(WelfordSlot *sl, double v, double n) {
    double d1 = v - (sl->mean + sl->c_mean);
    neumaier_ref(&sl->mean, &sl->c_mean, d1 / n);
    double d2 = v - (sl->mean + sl->c_mean);
    neumaier_ref(&sl->m2, &sl->c_m2, d1 * d2);
}

static double binop_ref(double l, double r, uint64_t op) {
    switch (op) {
        case 0: return l + r;
        case 1: return l - r;
        case 2: return l * r;
        case 3: return l / r;
        case 4: return r - l;
        case 5: return r / l;
        default: return l;
    }
}

static void test_dense_extrema(void) {
    struct guarded gsl = guard_page(), grow = guard_page();

    const double edges[] = {
        -0.0, 0.0, -INFINITY, INFINITY,
        u2f(0x7ff8000000000001ULL), // NormalNaN
        u2f(0x7ff0000000000002ULL), // Prometheus StaleNaN
        u2f(1ULL),                  // +min subnormal
        u2f(0x8000000000000001ULL), // -min subnormal
        -DBL_MAX, DBL_MAX,
        -1e26, 1e26, -1.0, 1.0, 42.5, -42.5
    };
    const size_t nedges = sizeof(edges) / sizeof(edges[0]);
    const uint64_t corr_sentinels[] = {
        0xdeadbeefcafebabeULL,
        0x7ff0000000000001ULL, // signaling NaN bit pattern
        0x8000000000000000ULL, // -0.0
        0x0000000000000000ULL,
        0x3ff0000000000000ULL,
        0x0000000000000001ULL
    };

    static const size_t byte_lens[] = {
        0, 7, 8, 15, 16, 24, 31, 32, 40, 48, 56, 63, 64, 80, 96, 480, 1920, 2040, 2048
    };
    for (size_t li = 0; li < sizeof(byte_lens) / sizeof(byte_lens[0]); li++) {
        size_t row_bytes = byte_lens[li];
        size_t slot_bytes = row_bytes * 2;
        size_t proc_steps = (row_bytes / 16) * 2;
        for (uint64_t is_max = 0; is_max < 2; is_max++) {
            for (int edge = 0; edge < 2; edge++) {
                size_t align_off = (edge == 0) ? 0 : ((li % 7) + 1);
                if (edge == 1 && align_off + slot_bytes > 4096) align_off = 0;
                unsigned char *bsl = (edge == 0) ? (gsl.end - slot_bytes) : (gsl.begin + align_off);
                unsigned char *brow = (edge == 0) ? (grow.end - row_bytes) : (grow.begin + align_off);

                unsigned char orig_sl[4096], expect_sl[4096], raw_row[2048];
                memset(orig_sl, 0x5a, slot_bytes);
                memset(raw_row, 0xa5, row_bytes);

                for (size_t i = 0; i < proc_steps; i++) {
                    Slot sl;
                    double v;
                    if (i < nedges * nedges) {
                        sl.value = edges[i / nedges];
                        v = edges[i % nedges];
                    } else {
                        sl.value = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3;
                        v = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3;
                    }
                    sl.correction = u2f(corr_sentinels[i % (sizeof(corr_sentinels) / sizeof(corr_sentinels[0]))]);
                    memcpy(orig_sl + i * 16, &sl, 16);
                    memcpy(raw_row + i * 8, &v, 8);
                }

                memcpy(expect_sl, orig_sl, slot_bytes);
                for (size_t i = 0; i < proc_steps; i++) {
                    Slot sl;
                    double v;
                    memcpy(&sl, expect_sl + i * 16, 16);
                    memcpy(&v, raw_row + i * 8, 8);
                    if ((!is_max && v < sl.value) || (is_max && v > sl.value)) {
                        sl.value = v;
                    }
                    memcpy(expect_sl + i * 16, &sl, 16);
                }

                if (slot_bytes > 0) memcpy(bsl, orig_sl, slot_bytes);
                if (row_bytes > 0) memcpy(brow, raw_row, row_bytes);

                zm_dense_extrema((Slot *)bsl, row_bytes, (const double *)brow, is_max);

                for (size_t i = 0; i < proc_steps; i++) {
                    Slot got, want;
                    memcpy(&got, bsl + i * 16, 16);
                    memcpy(&want, expect_sl + i * 16, 16);
                    assert(f2u(got.value) == f2u(want.value));
                    assert(f2u(got.correction) == f2u(want.correction));
                }
                size_t proc_slot_bytes = proc_steps * 16;
                assert(memcmp(bsl + proc_slot_bytes, orig_sl + proc_slot_bytes, slot_bytes - proc_slot_bytes) == 0);
            }
        }
    }

    // Explicit Cartesian product of all 16x16 edge pairs (256 steps = 2048B)
    Slot slots[256], ref[256];
    double row[256];
    for (uint64_t is_max = 0; is_max < 2; is_max++) {
        for (size_t a = 0; a < nedges; a++) {
            for (size_t b = 0; b < nedges; b++) {
                size_t idx = a * nedges + b;
                slots[idx].value = edges[a];
                slots[idx].correction = u2f(0xfeedface00000000ULL | idx);
                ref[idx] = slots[idx];
                row[idx] = edges[b];
                if ((!is_max && row[idx] < ref[idx].value) || (is_max && row[idx] > ref[idx].value)) {
                    ref[idx].value = row[idx];
                }
            }
        }
        zm_dense_extrema(slots, sizeof(row), row, is_max);
        for (size_t i = 0; i < 256; i++) {
            assert(f2u(slots[i].value) == f2u(ref[i].value));
            assert(f2u(slots[i].correction) == f2u(ref[i].correction));
        }
    }

    // Multi-chunk 1024-step fold over 16 rows
    Slot big_got[1024], big_ref[1024];
    double big_row[1024];
    for (size_t i = 0; i < 1024; i++) {
        double init = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 0.01;
        big_got[i] = (Slot){init, u2f(0x1234567800000000ULL | i)};
        big_ref[i] = big_got[i];
    }
    for (int r = 0; r < 16; r++) {
        uint64_t is_max = (uint64_t)(r & 1);
        for (size_t i = 0; i < 1024; i++) {
            big_row[i] = (i % 37 == 0) ? edges[(i + (size_t)r) % nedges]
                                       : ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 0.01;
            if ((!is_max && big_row[i] < big_ref[i].value) || (is_max && big_row[i] > big_ref[i].value)) {
                big_ref[i].value = big_row[i];
            }
        }
        for (size_t off = 0; off < 1024; off += 256) {
            zm_dense_extrema(big_got + off, 256 * 8, big_row + off, is_max);
        }
        for (size_t i = 0; i < 1024; i++) {
            assert(f2u(big_got[i].value) == f2u(big_ref[i].value));
            assert(f2u(big_got[i].correction) == f2u(big_ref[i].correction));
        }
    }

    release_page(gsl);
    release_page(grow);
}

static void test_dense_binop_f64(void) {
    struct guarded gdst = guard_page(), grhs = guard_page(), gsc = guard_page();

    const double edges[] = {
        -0.0, 0.0, -INFINITY, INFINITY, NAN,
        u2f(1ULL), u2f(0x8000000000000001ULL),
        1e26, -1e26, 1.0, -1.0, 3.25, -2.5, 1e308, -1e308, 1e-308
    };
    const size_t nedges = sizeof(edges) / sizeof(edges[0]);
    static const size_t byte_lens[] = {
        0, 7, 8, 24, 31, 32, 40, 56, 63, 64, 96, 128, 480, 1920, 4064, 4096
    };

    for (size_t li = 0; li < sizeof(byte_lens) / sizeof(byte_lens[0]); li++) {
        size_t bytes = byte_lens[li];
        size_t proc_elems = (bytes / 32) * 4;
        for (uint64_t op = 0; op <= 5; op++) {
            for (int is_scalar = 0; is_scalar < 2; is_scalar++) {
                for (int edge = 0; edge < 2; edge++) {
                    size_t align_off = (edge == 0) ? 0 : ((li + (size_t)op) % 7 + 1);
                    if (edge == 1 && align_off + bytes > 4096) align_off = 0;
                    unsigned char *bdst = (edge == 0) ? (gdst.end - bytes) : (gdst.begin + align_off);
                    unsigned char *brhs = (edge == 0) ? (grhs.end - bytes) : (grhs.begin + align_off);
                    unsigned char *bsc = (edge == 0) ? (gsc.end - 8) : (gsc.begin + align_off);

                    unsigned char orig_dst[4096], expect_dst[4096], raw_rhs[4096];
                    memset(orig_dst, 0x5a, bytes);
                    memset(raw_rhs, 0xa5, bytes);

                    double sc = edges[(li + (size_t)op) % nedges];
                    for (size_t i = 0; i < proc_elems; i++) {
                        double l = (i < nedges * nedges) ? edges[i / nedges]
                                                         : ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-2;
                        double r = (i < nedges * nedges) ? edges[i % nedges]
                                                         : ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-2;
                        memcpy(orig_dst + i * 8, &l, 8);
                        memcpy(raw_rhs + i * 8, &r, 8);
                    }
                    memcpy(expect_dst, orig_dst, bytes);
                    for (size_t i = 0; i < proc_elems; i++) {
                        double l, r;
                        memcpy(&l, expect_dst + i * 8, 8);
                        if (is_scalar) r = sc;
                        else memcpy(&r, raw_rhs + i * 8, 8);
                        double out = binop_ref(l, r, op);
                        memcpy(expect_dst + i * 8, &out, 8);
                    }

                    if (bytes > 0) memcpy(bdst, orig_dst, bytes);
                    if (is_scalar) {
                        memcpy(bsc, &sc, 8);
                        zm_dense_binop_f64((double *)bdst, bytes, NULL, (const double *)bsc, op);
                    } else {
                        if (bytes > 0) memcpy(brhs, raw_rhs, bytes);
                        zm_dense_binop_f64((double *)bdst, bytes, (const double *)brhs, NULL, op);
                    }

                    for (size_t i = 0; i < proc_elems; i++) {
                        double got, want;
                        memcpy(&got, bdst + i * 8, 8);
                        memcpy(&want, expect_dst + i * 8, 8);
                        if (isnan(want)) assert(isnan(got));
                        else assert(f2u(got) == f2u(want));
                    }
                    size_t proc_bytes = proc_elems * 8;
                    assert(memcmp(bdst + proc_bytes, orig_dst + proc_bytes, bytes - proc_bytes) == 0);
                }
            }
        }
    }

    // Test both-NULL no-op, dst == rhs_vec aliasing, dst == rhs_scalar aliasing, and 1024-step chunking
    double buf[1024], ref[1024], rhs_big[1024];
    for (uint64_t op = 0; op <= 5; op++) {
        for (size_t i = 0; i < 1024; i++) {
            buf[i] = edges[i % nedges];
            ref[i] = buf[i];
        }
        // NULL + NULL -> must leave buf untouched
        zm_dense_binop_f64(buf, 4096, NULL, NULL, op);
        assert(memcmp(buf, ref, sizeof(buf)) == 0);

        // Self-aliasing vector mode: dst == rhs_vec
        for (size_t i = 0; i < 512; i++) ref[i] = binop_ref(buf[i], buf[i], op);
        zm_dense_binop_f64(buf, 512 * 8, buf, NULL, op);
        for (size_t i = 0; i < 512; i++) {
            if (isnan(ref[i])) assert(isnan(buf[i]));
            else assert(f2u(buf[i]) == f2u(ref[i]));
        }

        // Self-aliasing scalar mode: rhs_scalar == &buf[0]
        for (size_t i = 0; i < 512; i++) buf[i] = edges[(i + 3) % nedges];
        double sc0 = buf[0];
        for (size_t i = 0; i < 512; i++) ref[i] = binop_ref(buf[i], sc0, op);
        zm_dense_binop_f64(buf, 512 * 8, NULL, &buf[0], op);
        for (size_t i = 0; i < 512; i++) {
            if (isnan(ref[i])) assert(isnan(buf[i]));
            else assert(f2u(buf[i]) == f2u(ref[i]));
        }

        // 1024-step multi-chunk (2 x 512 steps)
        for (size_t i = 0; i < 1024; i++) {
            buf[i] = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 0.125;
            rhs_big[i] = edges[(i * 7 + (size_t)op) % nedges];
            ref[i] = binop_ref(buf[i], rhs_big[i], op);
        }
        zm_dense_binop_f64(buf, 512 * 8, rhs_big, NULL, op);
        zm_dense_binop_f64(buf + 512, 512 * 8, rhs_big + 512, NULL, op);
        for (size_t i = 0; i < 1024; i++) {
            if (isnan(ref[i])) assert(isnan(buf[i]));
            else assert(f2u(buf[i]) == f2u(ref[i]));
        }
    }

    release_page(gdst);
    release_page(grhs);
    release_page(gsc);
}

static void test_dense_welford(void) {
    struct guarded gsl = guard_page(), grow = guard_page(), gn = guard_page();

    const double tricky[] = {
        1e26, 1.0, -1e26, -0.0, 0.0, -1e-35, 2.0, 1e-200, 3.5, -5.0,
        5.0, u2f(1ULL), u2f(0x8000000000000001ULL), 1e15, -1e15, 0.125
    };
    const size_t ntricky = sizeof(tricky) / sizeof(tricky[0]);

    static const size_t byte_lens[] = {
        0, 7, 8, 15, 16, 24, 31, 32, 48, 64, 480, 1008, 1016, 1024
    };
    for (size_t li = 0; li < sizeof(byte_lens) / sizeof(byte_lens[0]); li++) {
        size_t row_bytes = byte_lens[li];
        size_t slot_bytes = row_bytes * 4;
        size_t proc_steps = (row_bytes / 16) * 2;
        for (int edge = 0; edge < 2; edge++) {
            size_t align_off = (edge == 0) ? 0 : ((li % 7) + 1);
            if (edge == 1 && align_off + slot_bytes > 4096) align_off = 0;
            unsigned char *bsl = (edge == 0) ? (gsl.end - slot_bytes) : (gsl.begin + align_off);
            unsigned char *brow = (edge == 0) ? (grow.end - row_bytes) : (grow.begin + align_off);
            unsigned char *bn = (edge == 0) ? (gn.end - 8) : (gn.begin + align_off);

            unsigned char orig_sl[4096], expect_sl[4096], raw_row[1024];
            memset(orig_sl, 0x5a, slot_bytes);
            memset(raw_row, 0xa5, row_bytes);

            for (size_t i = 0; i < proc_steps; i++) {
                WelfordSlot sl = { tricky[i % ntricky], 0.0, 0.0, 0.0 };
                memcpy(orig_sl + i * 32, &sl, 32);
            }
            if (slot_bytes > 0) memcpy(bsl, orig_sl, slot_bytes);
            memcpy(expect_sl, orig_sl, slot_bytes);

            // Feed 12 rows (n = 2..13) exercising cancellation, signed zeros, subnormals, equal |sum|==|inc|
            for (int r = 2; r <= 13; r++) {
                double n_f64 = (double)r;
                memcpy(bn, &n_f64, 8);
                for (size_t i = 0; i < proc_steps; i++) {
                    double v = (i < 32) ? tricky[(i + (size_t)r * 3) % ntricky]
                                        : (((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3
                                           + (((i + (size_t)r) % 5 == 0) ? 1e12 : 0.0));
                    memcpy(raw_row + i * 8, &v, 8);
                    WelfordSlot ref_sl;
                    memcpy(&ref_sl, expect_sl + i * 32, 32);
                    welford_push_ref(&ref_sl, v, n_f64);
                    memcpy(expect_sl + i * 32, &ref_sl, 32);
                }
                if (row_bytes > 0) memcpy(brow, raw_row, row_bytes);
                zm_dense_welford((WelfordSlot *)bsl, row_bytes, (const double *)brow, (const double *)bn);
            }

            for (size_t i = 0; i < proc_steps; i++) {
                WelfordSlot got, want;
                memcpy(&got, bsl + i * 32, 32);
                memcpy(&want, expect_sl + i * 32, 32);
                assert(f2u(got.mean) == f2u(want.mean));
                assert(f2u(got.c_mean) == f2u(want.c_mean));
                assert(f2u(got.m2) == f2u(want.m2));
                assert(f2u(got.c_m2) == f2u(want.c_m2));
            }
            size_t proc_slot_bytes = proc_steps * 32;
            assert(memcmp(bsl + proc_slot_bytes, orig_sl + proc_slot_bytes, slot_bytes - proc_slot_bytes) == 0);
        }
    }

    // Non-finite / overflow detection: non-finite lanes produce non-finite state while sibling lanes stay 0-ULP exact
    WelfordSlot sp[8], sp_ref[8];
    memset(sp, 0, sizeof(sp));
    double init_vals[8] = { -0.0, 1.0, 2.0, 3.0, 1e308, -0.0, 1e26, 7.5 };
    for (int i = 0; i < 8; i++) {
        sp[i].mean = init_vals[i];
        sp_ref[i] = sp[i];
    }
    double row1[8] = { -0.0, NAN, 4.0, INFINITY, -1e308, -INFINITY, 1.0, -7.5 };
    double row2[8] = { 0.0, 5.0, 6.0, 2.0, 0.0, 1.0, -1e26, 7.5 };
    double n2 = 2.0, n3 = 3.0;
    zm_dense_welford(sp, sizeof(row1), row1, &n2);
    zm_dense_welford(sp, sizeof(row2), row2, &n3);
    for (int i = 0; i < 8; i++) {
        welford_push_ref(&sp_ref[i], row1[i], n2);
        welford_push_ref(&sp_ref[i], row2[i], n3);
    }
    // Finite lanes: 0, 2, 6, 7 -> 0-ULP bit-exact!
    int finite_lanes[] = {0, 2, 6, 7};
    for (size_t k = 0; k < 4; k++) {
        int i = finite_lanes[k];
        assert(isfinite(sp[i].mean) && isfinite(sp[i].c_mean) && isfinite(sp[i].m2) && isfinite(sp[i].c_m2));
        assert(f2u(sp[i].mean) == f2u(sp_ref[i].mean));
        assert(f2u(sp[i].c_mean) == f2u(sp_ref[i].c_mean));
        assert(f2u(sp[i].m2) == f2u(sp_ref[i].m2));
        assert(f2u(sp[i].c_m2) == f2u(sp_ref[i].c_m2));
    }
    // Non-finite / overflow lanes: 1 (NaN), 3 (+Inf), 4 (1e308 - -1e308 overflow), 5 (-Inf)
    int bad_lanes[] = {1, 3, 4, 5};
    for (size_t k = 0; k < 4; k++) {
        int i = bad_lanes[k];
        assert(!(isfinite(sp[i].mean) && isfinite(sp[i].c_mean) && isfinite(sp[i].m2) && isfinite(sp[i].c_m2)));
    }

    // 1024-step multi-chunk (8 x 128 steps) over 25 rows
    WelfordSlot big_got[1024], big_ref[1024];
    double big_row[1024];
    memset(big_got, 0, sizeof(big_got));
    for (size_t i = 0; i < 1024; i++) {
        big_got[i].mean = tricky[i % ntricky];
        big_ref[i] = big_got[i];
    }
    for (int r = 2; r <= 25; r++) {
        double nf = (double)r;
        for (size_t i = 0; i < 1024; i++) {
            big_row[i] = (i % 19 == 0) ? tricky[(i + (size_t)r) % ntricky]
                                       : ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-2;
            welford_push_ref(&big_ref[i], big_row[i], nf);
        }
        for (size_t off = 0; off < 1024; off += 128) {
            zm_dense_welford(big_got + off, 128 * 8, big_row + off, &nf);
        }
    }
    for (size_t i = 0; i < 1024; i++) {
        assert(f2u(big_got[i].mean) == f2u(big_ref[i].mean));
        assert(f2u(big_got[i].c_mean) == f2u(big_ref[i].c_mean));
        assert(f2u(big_got[i].m2) == f2u(big_ref[i].m2));
        assert(f2u(big_got[i].c_m2) == f2u(big_ref[i].c_m2));
    }

    release_page(gsl);
    release_page(grow);
    release_page(gn);
}

int main(void) {
    test_dense_extrema();
    test_dense_binop_f64();
    test_dense_welford();
    printf("all 3 v8 PromQL dense leaves verified with guard pages (0-ULP bit-exact)\n");
    return 0;
}

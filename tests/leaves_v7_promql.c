// Dual-arch guard-page & 0-ULP verification host for the 0.7.0 PromQL zerolang leaves.
#include <assert.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_welford_var4\nzm_welford_var4:\n.incbin \"welford_var4.bin\"\n"
    ".balign 32\n.globl zm_point24_extrema\nzm_point24_extrema:\n.incbin \"point24_extrema.bin\"\n"
    ".balign 32\n.globl zm_point24_clamp\nzm_point24_clamp:\n.incbin \"point24_clamp.bin\"\n"
    ".balign 32\n.globl zm_point24_div_scalar\nzm_point24_div_scalar:\n.incbin \"point24_div_scalar.bin\"\n"
    ".balign 32\n.globl zm_hist_scale\nzm_hist_scale:\n.incbin \"hist_scale.bin\"\n"
    ".popsection\n"
);

typedef struct {
    int64_t ts;
    double val;
    int64_t st;
} Point24;

extern void zm_welford_var4(
    const Point24 *p0,
    const Point24 *p1,
    const Point24 *p2,
    const Point24 *p3,
    size_t limit,
    double *state
);
extern uint64_t zm_point24_extrema(const Point24 *pts, size_t limit, uint64_t *state);
extern void zm_point24_clamp(Point24 *pts, size_t limit, const double *bounds);
extern void zm_point24_div_scalar(Point24 *pts, size_t limit, const double *scalar, uint64_t reverse);
extern uint64_t zm_hist_scale(double *buckets, size_t bytes, const double *factor, uint64_t is_div);

static uint64_t rng_s = 0x517cc1b727220a95ULL;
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

static void neumaier(double *s, double *c, double inc) {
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

static double go_min(double x, double y) {
    if ((isinf(x) && signbit(x)) || (isinf(y) && signbit(y))) return -INFINITY;
    if (isnan(x) || isnan(y)) return NAN;
    if (x == 0.0 && y == 0.0) return signbit(x) ? x : y;
    return (x < y) ? x : y;
}

static double go_max(double x, double y) {
    if ((isinf(x) && !signbit(x)) || (isinf(y) && !signbit(y))) return INFINITY;
    if (isnan(x) || isnan(y)) return NAN;
    if (x == 0.0 && y == 0.0) return signbit(x) ? y : x;
    return (x > y) ? x : y;
}

static void test_welford_var4(void) {
    struct guarded g0 = guard_page(), g1 = guard_page(), g2 = guard_page(), g3 = guard_page();
    struct guarded gst = guard_page();

    // Test lengths including 0, 1, 2, 16, 127, 128 (max chunk) at both right-edge and unaligned left-edge.
    static const size_t lens[] = {0, 1, 2, 3, 15, 16, 63, 127, 128};
    for (size_t li = 0; li < sizeof(lens) / sizeof(lens[0]); li++) {
        size_t chunk = lens[li];
        size_t limit = (chunk == 0) ? 0 : (chunk - 1) * 24 + 1;
        size_t span = limit + 16;

        for (int edge = 0; edge < 2; edge++) {
            size_t align_off = (edge == 0) ? 0 : ((li % 7) + 1);
            unsigned char *b0 = (edge == 0) ? (g0.end - span) : (g0.begin + align_off);
            unsigned char *b1 = (edge == 0) ? (g1.end - span) : (g1.begin + align_off);
            unsigned char *b2 = (edge == 0) ? (g2.end - span) : (g2.begin + align_off);
            unsigned char *b3 = (edge == 0) ? (g3.end - span) : (g3.begin + align_off);
            unsigned char *bst = (edge == 0) ? (gst.end - 160) : (gst.begin + align_off);

            Point24 s[4][128];
            double init_mean[4];
            for (int k = 0; k < 4; k++) {
                init_mean[k] = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3;
                for (size_t i = 0; i < chunk; i++) {
                    s[k][i].ts = 1700000000000LL + (int64_t)i * 15000;
                    s[k][i].val = ((double)(int64_t)(next_u64() & 0xfffff) - 500000.0) * 1e-3
                                  + ((i % 7 == 0) ? 1e9 : 0.0);
                    s[k][i].st = 0;
                }
            }
            if (chunk > 0) {
                memcpy(b0, s[0], span);
                memcpy(b1, s[1], span);
                memcpy(b2, s[2], span);
                memcpy(b3, s[3], span);
            }
            double st[20];
            memset(st, 0, sizeof(st));
            for (int k = 0; k < 4; k++) st[k] = init_mean[k];
            st[16] = 2.0; st[17] = 2.0; st[18] = 1.0; st[19] = 1.0;
            memcpy(bst, st, sizeof(st));

            zm_welford_var4(
                (const Point24 *)b0, (const Point24 *)b1,
                (const Point24 *)b2, (const Point24 *)b3,
                limit, (double *)bst
            );
            memcpy(st, bst, sizeof(st));

            for (int k = 0; k < 4; k++) {
                double mean = init_mean[k], c_mean = 0.0, aux = 0.0, c_aux = 0.0;
                for (size_t i = 0; i < chunk; i++) {
                    double n = (double)(i + 2);
                    double x = s[k][i].val;
                    double d1 = x - (mean + c_mean);
                    neumaier(&mean, &c_mean, d1 / n);
                    double d2 = x - (mean + c_mean);
                    neumaier(&aux, &c_aux, d1 * d2);
                }
                assert(f2u(st[k]) == f2u(mean));
                assert(f2u(st[4 + k]) == f2u(c_mean));
                assert(f2u(st[8 + k]) == f2u(aux));
                assert(f2u(st[12 + k]) == f2u(c_aux));
            }
            double expect_n = (double)(chunk + 2);
            assert(f2u(st[16]) == f2u(expect_n));
        }
    }

    // Multi-chunk (200 points = 128 + 71 after initial element) + Inf/NaN/-0.0/overflow lanes.
    Point24 mc[4][200];
    for (int k = 0; k < 4; k++) {
        for (int i = 0; i < 200; i++) {
            mc[k][i].ts = i * 1000;
            mc[k][i].val = (k == 0 && i < 10) ? -0.0 : (((double)(i * 17 + k) * 0.13) - 10.0);
            mc[k][i].st = 0;
        }
    }
    mc[1][135].val = NAN;
    mc[2][42].val = INFINITY;
    mc[3][0].val = 1e308;
    mc[3][1].val = -1e308;
    double st[20];
    memset(st, 0, sizeof(st));
    for (int k = 0; k < 4; k++) st[k] = mc[k][0].val;
    st[16] = 2.0; st[17] = 2.0; st[18] = 1.0; st[19] = 1.0;
    zm_welford_var4(&mc[0][1], &mc[1][1], &mc[2][1], &mc[3][1], 127 * 24 + 1, st);
    zm_welford_var4(&mc[0][129], &mc[1][129], &mc[2][129], &mc[3][129], 70 * 24 + 1, st);
    // Lane 0: finite & 0-ULP bit-exact (including -0.0!)
    double mean = mc[0][0].val, cm = 0.0, aux = 0.0, ca = 0.0;
    for (int i = 1; i < 200; i++) {
        double n = (double)(i + 1);
        double d1 = mc[0][i].val - (mean + cm);
        neumaier(&mean, &cm, d1 / n);
        double d2 = mc[0][i].val - (mean + cm);
        neumaier(&aux, &ca, d1 * d2);
    }
    assert(isfinite(st[0]) && isfinite(st[4]) && isfinite(st[8]) && isfinite(st[12]));
    assert(f2u(st[0]) == f2u(mean) && f2u(st[4]) == f2u(cm));
    assert(f2u(st[8]) == f2u(aux) && f2u(st[12]) == f2u(ca));
    // Lanes 1, 2, 3: non-finite so wrapper falls back to exact Prometheus scalar.
    for (int k = 1; k < 4; k++) {
        assert(!(isfinite(st[k]) && isfinite(st[4 + k]) && isfinite(st[8 + k]) && isfinite(st[12 + k])));
    }

    release_page(g0); release_page(g1); release_page(g2); release_page(g3); release_page(gst);
}

static void test_point24_extrema(void) {
    struct guarded gp = guard_page(), gst = guard_page();
    static const size_t groups_list[] = {0, 1, 2, 3, 17, 40};
    for (size_t gi = 0; gi < sizeof(groups_list) / sizeof(groups_list[0]); gi++) {
        size_t groups = groups_list[gi];
        size_t limit = (groups == 0) ? 0 : (groups - 1) * 96 + 1;
        size_t span = limit + 95;
        for (int edge = 0; edge < 2; edge++) {
            size_t align_off = (edge == 0) ? 0 : ((gi % 7) + 1);
            unsigned char *bp = (edge == 0) ? (gp.end - span) : (gp.begin + align_off);
            unsigned char *bst = (edge == 0) ? (gst.end - 16) : (gst.begin + align_off);

            Point24 pts[160];
            size_t n = groups * 4;
            for (size_t i = 0; i < n; i++) {
                pts[i].ts = 1000 + (int64_t)i;
                pts[i].val = (i == 0) ? 0.0 : ((double)(int64_t)(next_u64() & 0xffff) - 32000.0) * 0.25;
                pts[i].st = 0;
            }
            if (n > 0) {
                pts[0].val = 0.0; // +0.0 is clean!
                if (n >= 4) {
                    pts[1].val = u2f(1ULL); // positive subnormal is clean!
                    pts[2].val = INFINITY;  // +Inf is clean!
                    pts[3].val = -INFINITY; // -Inf is clean!
                }
                memcpy(bp, pts, n * 24);
            }
            uint64_t init_st[2] = {n > 0 ? f2u(pts[0].val) : 0, n > 0 ? f2u(pts[0].val) : 0};
            memcpy(bst, init_st, 16);
            uint64_t sp = zm_point24_extrema((const Point24 *)bp, limit, (uint64_t *)bst);
            assert(sp == 0);
            uint64_t out_st[2];
            memcpy(out_st, bst, 16);
            if (n > 0) {
                double rmin = pts[0].val, rmax = pts[0].val;
                for (size_t i = 1; i < n; i++) {
                    if (pts[i].val < rmin) rmin = pts[i].val;
                    if (pts[i].val > rmax) rmax = pts[i].val;
                }
                assert(out_st[0] == f2u(rmin));
                assert(out_st[1] == f2u(rmax));

                // Inject -0.0 and NaN at every lane offset (0, 1, 2, 3, n-1)
                size_t positions[5] = {0, 1, 2, 3, n - 1};
                double bads[2] = {-0.0, NAN};
                for (int bi = 0; bi < 2; bi++) {
                    for (int pi = 0; pi < 5; pi++) {
                        size_t pos = positions[pi];
                        double saved = pts[pos].val;
                        pts[pos].val = bads[bi];
                        memcpy(bp, pts, n * 24);
                        init_st[0] = f2u(1.0);
                        init_st[1] = f2u(1.0);
                        memcpy(bst, init_st, 16);
                        assert(zm_point24_extrema((const Point24 *)bp, limit, (uint64_t *)bst) == 1);
                        pts[pos].val = saved;
                    }
                }
            }
        }
    }
    release_page(gp); release_page(gst);
}

static void test_point24_clamp(void) {
    struct guarded gp = guard_page(), gb = guard_page();
    static const double test_vals[] = {
        -100.0, -0.0, 0.0, 0.5, 100.0, NAN, INFINITY, -INFINITY,
        5e-324, -5e-324, -1.0, 1.0
    };
    static const double bound_pairs[][2] = {
        {-1.0, 1.0}, {0.0, 1.0}, {-0.0, 1.0}, {-1.0, 0.0}, {-1.0, -0.0},
        {-0.0, 0.0}, {0.0, -0.0}, {0.0, INFINITY}, {-INFINITY, 0.0}, {-INFINITY, INFINITY}
    };
    static const size_t groups_list[] = {0, 1, 2, 40};
    for (size_t gi = 0; gi < sizeof(groups_list) / sizeof(groups_list[0]); gi++) {
        size_t groups = groups_list[gi];
        size_t limit = (groups == 0) ? 0 : (groups - 1) * 96 + 1;
        size_t span = limit + 95;
        size_t n = groups * 4;
        for (size_t bi = 0; bi < sizeof(bound_pairs) / sizeof(bound_pairs[0]); bi++) {
            for (int edge = 0; edge < 2; edge++) {
                size_t align_off = (edge == 0) ? 0 : ((bi % 7) + 1);
                unsigned char *bp = (edge == 0) ? (gp.end - span) : (gp.begin + align_off);
                unsigned char *bb = (edge == 0) ? (gb.end - 16) : (gb.begin + align_off);
                Point24 pts[160], expect[160];
                for (size_t i = 0; i < n; i++) {
                    pts[i].ts = 7000 + (int64_t)i * 13;
                    pts[i].val = test_vals[i % (sizeof(test_vals) / sizeof(test_vals[0]))];
                    pts[i].st = 999 + (int64_t)i;
                    expect[i] = pts[i];
                    expect[i].val = go_max(bound_pairs[bi][0], go_min(bound_pairs[bi][1], expect[i].val));
                }
                if (n > 0) memcpy(bp, pts, n * 24);
                memcpy(bb, bound_pairs[bi], 16);
                zm_point24_clamp((Point24 *)bp, limit, (const double *)bb);
                if (n > 0) {
                    memcpy(pts, bp, n * 24);
                    for (size_t i = 0; i < n; i++) {
                        assert(pts[i].ts == expect[i].ts);
                        assert(pts[i].st == expect[i].st);
                        if (isnan(expect[i].val)) {
                            assert(isnan(pts[i].val));
                        } else {
                            assert(f2u(pts[i].val) == f2u(expect[i].val));
                        }
                    }
                }
            }
        }
    }
    release_page(gp); release_page(gb);
}

static void test_point24_div_scalar(void) {
    struct guarded gp = guard_page(), gs = guard_page();
    static const double test_vals[] = {
        -100.0, -0.0, 0.0, 1.5, 42.25, NAN, INFINITY, -INFINITY, 5e-324, -5e-324
    };
    static const double scalars[] = {3.14159, -2.5, 0.0, -0.0, INFINITY, -INFINITY, NAN};
    static const size_t groups_list[] = {0, 1, 2, 40};
    for (size_t gi = 0; gi < sizeof(groups_list) / sizeof(groups_list[0]); gi++) {
        size_t groups = groups_list[gi];
        size_t limit = (groups == 0) ? 0 : (groups - 1) * 96 + 1;
        size_t span = limit + 95;
        size_t n = groups * 4;
        for (size_t si = 0; si < sizeof(scalars) / sizeof(scalars[0]); si++) {
            for (uint64_t rev = 0; rev < 2; rev++) {
                for (int edge = 0; edge < 2; edge++) {
                    size_t align_off = (edge == 0) ? 0 : ((si % 7) + 1);
                    unsigned char *bp = (edge == 0) ? (gp.end - span) : (gp.begin + align_off);
                    unsigned char *bs = (edge == 0) ? (gs.end - 8) : (gs.begin + align_off);
                    Point24 pts[160], expect[160];
                    for (size_t i = 0; i < n; i++) {
                        pts[i].ts = 5000 + (int64_t)i * 19;
                        pts[i].val = test_vals[i % (sizeof(test_vals) / sizeof(test_vals[0]))];
                        pts[i].st = 123 + (int64_t)i;
                        expect[i] = pts[i];
                        expect[i].val = rev ? (scalars[si] / expect[i].val) : (expect[i].val / scalars[si]);
                    }
                    if (n > 0) memcpy(bp, pts, n * 24);
                    memcpy(bs, &scalars[si], 8);
                    zm_point24_div_scalar((Point24 *)bp, limit, (const double *)bs, rev);
                    if (n > 0) {
                        memcpy(pts, bp, n * 24);
                        for (size_t i = 0; i < n; i++) {
                            assert(pts[i].ts == expect[i].ts);
                            assert(pts[i].st == expect[i].st);
                            if (isnan(expect[i].val)) {
                                assert(isnan(pts[i].val));
                            } else {
                                assert(f2u(pts[i].val) == f2u(expect[i].val));
                            }
                        }
                    }
                }
            }
        }
    }
    release_page(gp); release_page(gs);
}

static void test_hist_scale(void) {
    struct guarded gb = guard_page(), gf = guard_page();
    static const size_t byte_lens[] = {0, 7, 8, 56, 63, 64, 65, 127, 128, 512, 4096};
    for (size_t bi = 0; bi < sizeof(byte_lens) / sizeof(byte_lens[0]); bi++) {
        size_t bytes = byte_lens[bi];
        size_t proc_elems = (bytes / 64) * 8;
        for (uint64_t is_div = 0; is_div < 2; is_div++) {
            for (int edge = 0; edge < 2; edge++) {
                size_t align_off = (edge == 0) ? 0 : ((bi % 7) + 1);
                if (edge == 1 && align_off + bytes > 4096) align_off = 0;
                unsigned char *bb = (edge == 0) ? (gb.end - bytes) : (gb.begin + align_off);
                unsigned char *bf = (edge == 0) ? (gf.end - 8) : (gf.begin + align_off);

                unsigned char orig[4096], expect[4096];
                memset(orig, 0x5a, bytes);
                for (size_t i = 0; i < proc_elems; i++) {
                    double v = (double)(i + 1) * 1.25;
                    if (i == 3) v = NAN;
                    if (i == 5) v = INFINITY;
                    memcpy(orig + i * 8, &v, 8);
                }
                double factor = 2.5;
                memcpy(expect, orig, bytes);
                for (size_t i = 0; i < proc_elems; i++) {
                    double v;
                    memcpy(&v, expect + i * 8, 8);
                    v = is_div ? (v / factor) : (v * factor);
                    memcpy(expect + i * 8, &v, 8);
                }
                memcpy(bb, orig, bytes);
                memcpy(bf, &factor, 8);
                uint64_t hz = zm_hist_scale((double *)bb, bytes, (const double *)bf, is_div);
                assert(hz == 0);
                // Verify processed elements AND untouched partial tail bytes!
                for (size_t i = 0; i < proc_elems; i++) {
                    double got, want;
                    memcpy(&got, bb + i * 8, 8);
                    memcpy(&want, expect + i * 8, 8);
                    if (isnan(want)) assert(isnan(got));
                    else assert(f2u(got) == f2u(want));
                }
                assert(memcmp(bb + proc_elems * 8, orig + proc_elems * 8, bytes - proc_elems * 8) == 0);

                // Inject +0.0, -0.0, and underflow-to-zero at lane 0..7 and last lane
                if (proc_elems > 0) {
                    static const double zvals[] = {0.0, -0.0};
                    for (int zi = 0; zi < 2; zi++) {
                        size_t test_pos[] = {0, 1, 2, 3, 4, 5, 6, 7, proc_elems - 1};
                        for (size_t pi = 0; pi < sizeof(test_pos) / sizeof(test_pos[0]); pi++) {
                            size_t pos = test_pos[pi];
                            if (pos >= proc_elems) continue;
                            memcpy(bb, orig, bytes);
                            memcpy(bb + pos * 8, &zvals[zi], 8);
                            assert(zm_hist_scale((double *)bb, bytes, (const double *)bf, is_div) == 1);
                        }
                    }
                    // Underflow to zero: 5e-324 / 2.5 == 0.0 (is_div=1) or 5e-324 * 0.1 == 0.0 (is_div=0)
                    memcpy(bb, orig, bytes);
                    double tiny = u2f(1ULL);
                    memcpy(bb + (proc_elems - 1) * 8, &tiny, 8);
                    double uf_fac = is_div ? 2.5 : 0.1;
                    memcpy(bf, &uf_fac, 8);
                    assert(zm_hist_scale((double *)bb, bytes, (const double *)bf, is_div) == 1);
                }
            }
        }
    }
    release_page(gb); release_page(gf);
}

int main(void) {
    test_welford_var4();
    test_point24_extrema();
    test_point24_clamp();
    test_point24_div_scalar();
    test_hist_scale();
    printf("all 5 v7 PromQL leaves verified with guard pages (0-ULP bit-exact)\n");
    return 0;
}

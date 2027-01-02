// Dual-arch guard-page & 0-ULP verification host for hist_combine_kahan zerolang leaf.
#include <assert.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_hist_combine_kahan\nzm_hist_combine_kahan:\n.incbin \"hist_combine_kahan.bin\"\n"
    ".popsection\n"
);

extern uint64_t zm_hist_combine_kahan(
    double *dst,
    double *comp,
    const double *src,
    size_t bytes,
    const double *factor,
    uint64_t flags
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

static double scale_val(double x, double f, int is_div) {
    if (!is_div) {
        return f * x;
    }
    if (f == 1.0) {
        return x;
    }
    return x / f;
}

// Exact match for crates/zm-promql/src/aggregators.rs::kahan_add.
static void ref_kahan_add(double *sum, double *c, double inc) {
    double t = *sum + inc;
    if (isinf(t) || isinf(*sum) || isinf(inc)) {
        *sum = t;
        *c = 0.0;
        return;
    }
    if (fabs(*sum) >= fabs(inc)) {
        *c += (*sum - t) + inc;
    } else {
        *c += (inc - t) + *sum;
    }
    *sum = t;
}

static uint64_t ref_combine(
    double *dst,
    double *comp,
    const double *src,
    size_t proc_elems,
    double factor,
    uint64_t flags
) {
    int is_div = (int)(flags & 1ULL);
    int has_comp = (int)((flags >> 1) & 1ULL);
    uint64_t hz = 0;
    if (has_comp && comp == NULL) {
        return 0;
    }
    for (size_t i = 0; i < proc_elems; i++) {
        double sc = scale_val(src[i], factor, is_div);
        if (has_comp) {
            ref_kahan_add(&dst[i], &comp[i], sc);
            if (dst[i] == 0.0 && comp[i] == 0.0) {
                hz = 1;
            }
        } else {
            dst[i] += sc;
            if (dst[i] == 0.0) {
                hz = 1;
            }
        }
    }
    return hz;
}

static void assert_f64_exact(double got, double want) {
    if (isnan(want)) {
        assert(isnan(got));
    } else {
        assert(f2u(got) == f2u(want));
    }
}

// 1. Guard-page boundary, alignment, partial tail, and all 4 flag modes across all bucket counts.
static void test_guard_pages_and_modes(void) {
    struct guarded gd = guard_page(), gc = guard_page(), gs = guard_page(), gf = guard_page();

    // Bucket counts: 0, 2, 4, 6, 16, 64, 160, 512 plus unaligned/partial-tail byte counts.
    static const size_t byte_lens[] = {
        0, 7, 8, 15, 16, 23, 24, 31, 32, 47, 48, 64, 128, 512, 1280, 4096
    };
    static const double factors[] = {1.0, -1.0, 2.5, -0.375};

    for (size_t bi = 0; bi < sizeof(byte_lens) / sizeof(byte_lens[0]); bi++) {
        size_t bytes = byte_lens[bi];
        size_t proc_elems = (bytes / 16) * 2;

        for (size_t fi = 0; fi < sizeof(factors) / sizeof(factors[0]); fi++) {
            double factor = factors[fi];
            for (uint64_t flags = 0; flags < 4; flags++) {
                int has_comp = (int)((flags >> 1) & 1ULL);
                for (int edge = 0; edge < 2; edge++) {
                    size_t align_off = (edge == 0) ? 0 : ((bi + fi + flags) % 7 + 1);
                    if (edge == 1 && align_off + bytes > 4096) {
                        align_off = 0;
                    }
                    unsigned char *bd = (edge == 0) ? (gd.end - bytes) : (gd.begin + align_off);
                    unsigned char *bc = (edge == 0) ? (gc.end - bytes) : (gc.begin + align_off);
                    unsigned char *bs = (edge == 0) ? (gs.end - bytes) : (gs.begin + align_off);
                    unsigned char *bf = (edge == 0) ? (gf.end - 8) : (gf.begin + align_off);

                    unsigned char orig_d[4096], orig_c[4096], orig_s[4096];
                    unsigned char exp_d[4096], exp_c[4096];
                    memset(orig_d, 0x5a, bytes);
                    memset(orig_c, 0x6b, bytes);
                    memset(orig_s, 0x7c, bytes);

                    for (size_t i = 0; i < proc_elems; i++) {
                        double dv = ((double)(int64_t)(next_u64() & 0xfffff) - 400000.0) * 1e-2 + 1234.5;
                        if (dv == 0.0) dv = 1.5;
                        double cv = ((double)(int64_t)(next_u64() & 0x3ff) - 512.0) * 1e-13;
                        double sv = ((double)(int64_t)(next_u64() & 0xfffff) - 400000.0) * 1e-2 + 567.25;
                        if (sv == 0.0) sv = 2.25;
                        // Mix large/small magnitudes to exercise both branches of |sum| >= |inc|.
                        if ((i & 3) == 0) dv *= 1e9;
                        if ((i & 3) == 1) sv *= 1e9;
                        memcpy(orig_d + i * 8, &dv, 8);
                        memcpy(orig_c + i * 8, &cv, 8);
                        memcpy(orig_s + i * 8, &sv, 8);
                    }

                    memcpy(exp_d, orig_d, bytes);
                    memcpy(exp_c, orig_c, bytes);
                    double ref_d[512], ref_c[512], ref_s[512];
                    for (size_t i = 0; i < proc_elems; i++) {
                        memcpy(&ref_d[i], orig_d + i * 8, 8);
                        memcpy(&ref_c[i], orig_c + i * 8, 8);
                        memcpy(&ref_s[i], orig_s + i * 8, 8);
                    }
                    uint64_t want_hz = ref_combine(ref_d, has_comp ? ref_c : NULL, ref_s, proc_elems, factor, flags);
                    for (size_t i = 0; i < proc_elems; i++) {
                        memcpy(exp_d + i * 8, &ref_d[i], 8);
                        if (has_comp) memcpy(exp_c + i * 8, &ref_c[i], 8);
                    }

                    if (bytes > 0) {
                        memcpy(bd, orig_d, bytes);
                        memcpy(bc, orig_c, bytes);
                        memcpy(bs, orig_s, bytes);
                    }
                    memcpy(bf, &factor, 8);

                    // When has_comp == 0, alternate passing NULL vs dummy pointer to prove comp is untouched!
                    double *comp_arg = has_comp ? (double *)bc : ((edge == 0) ? NULL : (double *)bd);
                    uint64_t got_hz = zm_hist_combine_kahan(
                        (double *)bd, comp_arg, (const double *)bs, bytes, (const double *)bf, flags
                    );
                    assert(got_hz == want_hz);

                    for (size_t i = 0; i < proc_elems; i++) {
                        double gd_v, wd_v;
                        memcpy(&gd_v, bd + i * 8, 8);
                        memcpy(&wd_v, exp_d + i * 8, 8);
                        assert_f64_exact(gd_v, wd_v);
                        if (has_comp) {
                            double gc_v, wc_v;
                            memcpy(&gc_v, bc + i * 8, 8);
                            memcpy(&wc_v, exp_c + i * 8, 8);
                            assert_f64_exact(gc_v, wc_v);
                        }
                    }
                    // Verify partial tail bytes beyond proc_elems * 8 were completely untouched!
                    size_t tail_off = proc_elems * 8;
                    if (bytes > tail_off) {
                        assert(memcmp(bd + tail_off, orig_d + tail_off, bytes - tail_off) == 0);
                        if (has_comp) {
                            assert(memcmp(bc + tail_off, orig_c + tail_off, bytes - tail_off) == 0);
                        }
                    }
                }
            }
        }
    }

    // Verify nullable comp safety: has_comp=1 with comp=NULL returns 0 and leaves dst untouched.
    double dst4[4] = {1.0, 2.0, 3.0, 4.0};
    double src4[4] = {5.0, 6.0, 7.0, 8.0};
    double fac = 2.0;
    assert(zm_hist_combine_kahan(dst4, NULL, src4, sizeof(dst4), &fac, 2) == 0);
    assert(zm_hist_combine_kahan(dst4, NULL, src4, sizeof(dst4), &fac, 3) == 0);
    assert(f2u(dst4[0]) == f2u(1.0) && f2u(dst4[3]) == f2u(4.0));

    release_page(gd);
    release_page(gc);
    release_page(gs);
    release_page(gf);
}

// 2. Exact 0-ULP Neumaier cancellation (1e26 + 1.0 - 1e26) in both main loop and 16B tail.
static void test_neumaier_cancellation(void) {
    static const size_t counts[] = {2, 4, 6, 16, 64, 160, 512};
    static const double factors[] = {1.0, 2.0, 0.5};
    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        for (size_t fi = 0; fi < sizeof(factors) / sizeof(factors[0]); fi++) {
            for (uint64_t is_div = 0; is_div < 2; is_div++) {
                double f = factors[fi];
                uint64_t flags = 2ULL | is_div;
                double dst[512], comp[512], src1[512], src2[512];
                double rdst[512], rcomp[512];

                for (size_t i = 0; i < n; i++) {
                    dst[i] = 1e26;
                    comp[i] = 0.0;
                    // Choose src1 so scale_val(src1, f, is_div) == 1.0, and src2 so scale_val == -1e26.
                    src1[i] = is_div ? f : (1.0 / f);
                    src2[i] = is_div ? (-1e26 * f) : (-1e26 / f);
                    rdst[i] = dst[i];
                    rcomp[i] = comp[i];
                }

                uint64_t hz1 = zm_hist_combine_kahan(dst, comp, src1, n * 8, &f, flags);
                uint64_t rhz1 = ref_combine(rdst, rcomp, src1, n, f, flags);
                assert(hz1 == 0 && rhz1 == 0);
                for (size_t i = 0; i < n; i++) {
                    assert(f2u(dst[i]) == f2u(rdst[i]));
                    assert(f2u(comp[i]) == f2u(rcomp[i]));
                    assert(f2u(dst[i]) == f2u(1e26));
                    assert(f2u(comp[i]) == f2u(1.0));
                }

                // Step 2: add -1e26 -> dst becomes +0.0, comp stays 1.0!
                // Must NOT report has_zero because comp != 0.0!
                uint64_t hz2 = zm_hist_combine_kahan(dst, comp, src2, n * 8, &f, flags);
                uint64_t rhz2 = ref_combine(rdst, rcomp, src2, n, f, flags);
                assert(hz2 == 0 && rhz2 == 0);
                for (size_t i = 0; i < n; i++) {
                    assert(f2u(dst[i]) == f2u(rdst[i]));
                    assert(f2u(comp[i]) == f2u(rcomp[i]));
                    assert(dst[i] == 0.0);
                    assert(f2u(dst[i] + comp[i]) == f2u(1.0));
                }
            }
        }
    }
}

// 3. Zero-bucket detection across every lane (including main loop + 16B tail),
//    distinguishing (+5 + -5, comp == 0) vs (+5 + -5, comp != 0), -0.0, and underflow to zero.
static void test_zero_bucket_detection(void) {
    static const size_t counts[] = {2, 4, 6, 16, 64, 160, 512};
    static const double factors[] = {1.0, 2.5, -2.5};

    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        size_t positions[7] = {0, 1, 2, 3, 4, n - 2, n - 1};

        for (size_t fi = 0; fi < sizeof(factors) / sizeof(factors[0]); fi++) {
            double f = factors[fi];
            for (uint64_t flags = 0; flags < 4; flags++) {
                int is_div = (int)(flags & 1ULL);
                int has_comp = (int)((flags >> 1) & 1ULL);

                for (size_t pi = 0; pi < 7; pi++) {
                    size_t pos = positions[pi];
                    if (pos >= n) continue;

                    double dst[512], comp[512], src[512];
                    for (size_t i = 0; i < n; i++) {
                        dst[i] = 10.0 + (double)i;
                        comp[i] = 0.0;
                        src[i] = (f < 0.0) ? -1.0 : 1.0;
                    }
                    // Baseline: no zero bucket.
                    double d0[512], c0[512];
                    memcpy(d0, dst, n * 8);
                    memcpy(c0, comp, n * 8);
                    assert(zm_hist_combine_kahan(d0, has_comp ? c0 : NULL, src, n * 8, &f, flags) == 0);

                    // Case A: Exact cancellation +5.0 + (-5.0) == 0.0 with comp == 0.0 -> has_zero == 1.
                    memcpy(d0, dst, n * 8);
                    memcpy(c0, comp, n * 8);
                    double s0[512];
                    memcpy(s0, src, n * 8);
                    d0[pos] = 5.0;
                    s0[pos] = is_div ? (-5.0 * f) : (-5.0 / f);
                    assert(scale_val(s0[pos], f, is_div) == -5.0);
                    assert(zm_hist_combine_kahan(d0, has_comp ? c0 : NULL, s0, n * 8, &f, flags) == 1);
                    assert(d0[pos] == 0.0);
                    if (has_comp) assert(c0[pos] == 0.0);

                    // Case B: +5.0 + (-5.0) == 0.0 with non-zero comp == 1e-20 -> has_zero == 0 (when has_comp=1).
                    if (has_comp) {
                        memcpy(d0, dst, n * 8);
                        memcpy(c0, comp, n * 8);
                        d0[pos] = 5.0;
                        c0[pos] = 1e-20;
                        assert(zm_hist_combine_kahan(d0, c0, s0, n * 8, &f, flags) == 0);
                        assert(d0[pos] == 0.0);
                        assert(f2u(c0[pos]) == f2u(1e-20));
                    }

                    // Case C: -0.0 + (-0.0) == -0.0 with comp == -0.0 -> has_zero == 1 & sign bit exact!
                    memcpy(d0, dst, n * 8);
                    memcpy(c0, comp, n * 8);
                    memcpy(s0, src, n * 8);
                    d0[pos] = -0.0;
                    c0[pos] = -0.0;
                    s0[pos] = (f < 0.0) ? 0.0 : -0.0;
                    double rd = d0[pos], rc = c0[pos];
                    uint64_t rhz = ref_combine(&rd, has_comp ? &rc : NULL, &s0[pos], 1, f, flags);
                    assert(rhz == 1);
                    assert(zm_hist_combine_kahan(d0, has_comp ? c0 : NULL, s0, n * 8, &f, flags) == 1);
                    assert(f2u(d0[pos]) == f2u(rd));
                    if (has_comp) assert(f2u(c0[pos]) == f2u(rc));

                    // Case D: Underflow to zero (subnormal 5e-324 scaled to 0.0 added to 0.0).
                    if (fabs(f) != 1.0) {
                        memcpy(d0, dst, n * 8);
                        memcpy(c0, comp, n * 8);
                        memcpy(s0, src, n * 8);
                        d0[pos] = 0.0;
                        c0[pos] = 0.0;
                        s0[pos] = u2f(1ULL); // 5e-324
                        double uf_f = is_div ? 2.5 : 0.1;
                        assert(zm_hist_combine_kahan(d0, has_comp ? c0 : NULL, s0, n * 8, &uf_f, flags) == 1);
                    }
                }
            }
        }
    }
}

// 4. Exhaustive IEEE-754 special values (-0.0, +0.0, ±Inf, overflow-to-Inf, Inf-Inf, NaN, subnormals).
static void test_special_values_exhaustive(void) {
    static const double vals[] = {
        0.0, -0.0, 1.0, -1.0, 5.0, -5.0, 1e308, -1e308, 1e-308, -1e-308,
        5e-324, -5e-324, INFINITY, -INFINITY, NAN
    };
    static const double comps[] = {0.0, -0.0, 3.25, -1e-20, INFINITY, -INFINITY, NAN};
    static const double factors[] = {1.0, -1.0, 2.5, 0.0, -0.0, INFINITY, -INFINITY, NAN};
    const size_t nv = sizeof(vals) / sizeof(vals[0]);
    const size_t nc = sizeof(comps) / sizeof(comps[0]);
    const size_t nf = sizeof(factors) / sizeof(factors[0]);

    // Test batches of 2 (16B tail only), 4 (32B loop only), and 6 (32B loop + 16B tail)!
    static const size_t batch_sizes[] = {2, 4, 6};

    for (size_t bsi = 0; bsi < 3; bsi++) {
        size_t n = batch_sizes[bsi];
        for (size_t fi = 0; fi < nf; fi++) {
            double factor = factors[fi];
            for (uint64_t flags = 0; flags < 4; flags++) {
                int has_comp = (int)((flags >> 1) & 1ULL);
                for (size_t ci = 0; ci < nc; ci++) {
                    // Pack all (nv * nv) pairs of (dst, src) into chunks of size n.
                    size_t total = nv * nv;
                    for (size_t base = 0; base < total; base += n) {
                        double dst[6], comp[6], src[6];
                        double rdst[6], rcomp[6];
                        for (size_t k = 0; k < n; k++) {
                            size_t idx = (base + k) % total;
                            dst[k] = vals[idx / nv];
                            src[k] = vals[idx % nv];
                            comp[k] = comps[(ci + k) % nc];
                            rdst[k] = dst[k];
                            rcomp[k] = comp[k];
                        }
                        uint64_t want_hz = ref_combine(rdst, has_comp ? rcomp : NULL, src, n, factor, flags);
                        uint64_t got_hz = zm_hist_combine_kahan(dst, has_comp ? comp : NULL, src, n * 8, &factor, flags);
                        assert(got_hz == want_hz);
                        for (size_t k = 0; k < n; k++) {
                            assert_f64_exact(dst[k], rdst[k]);
                            if (has_comp) {
                                assert_f64_exact(comp[k], rcomp[k]);
                            }
                        }
                    }
                }
            }
        }
    }
}

int main(void) {
    test_guard_pages_and_modes();
    test_neumaier_cancellation();
    test_zero_bucket_detection();
    test_special_values_exhaustive();
    printf("hist_combine_kahan verified with guard pages across all 4 modes & IEEE-754 edge cases (0-ULP bit-exact)\n");
    return 0;
}

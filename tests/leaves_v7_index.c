// Dual-arch guard-page and differential ABI verification for v7 index/string leaves:
//   ascii_scan, postings_diff, postings_union
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

#define LEAF(name) ".balign 32\n.globl zm_" #name "\nzm_" #name ":\n.incbin \"" #name ".bin\"\n"
__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    LEAF(ascii_scan)
    LEAF(postings_diff)
    LEAF(postings_union)
    ".popsection\n"
);

extern uint64_t zm_ascii_scan(const uint8_t *bytes, size_t len);
extern size_t zm_postings_diff(const uint32_t *a, size_t bytes, const uint32_t *b, uint32_t *out, uint32_t *cursors);
extern size_t zm_postings_union(const uint32_t *a, size_t bytes, const uint32_t *b, uint32_t *out, uint32_t *state);

static uint64_t rng_s = 0x9e3779b97f4a7c15ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static size_t ref_diff_scalar(const uint32_t *a, size_t an, const uint32_t *b, size_t bn, uint32_t *out) {
    size_t i = 0, j = 0, k = 0;
    while (i < an && j < bn) {
        if (a[i] < b[j]) {
            out[k++] = a[i++];
        } else if (a[i] > b[j]) {
            j++;
        } else {
            i++;
            j++;
        }
    }
    while (i < an) out[k++] = a[i++];
    return k;
}

static size_t ref_union_scalar(const uint32_t *a, size_t an, const uint32_t *b, size_t bn, uint32_t *out) {
    size_t i = 0, j = 0, k = 0;
    while (i < an && j < bn) {
        uint32_t v;
        if (a[i] < b[j]) {
            v = a[i++];
        } else if (b[j] < a[i]) {
            v = b[j++];
        } else {
            v = a[i++];
            j++;
        }
        if (k == 0 || out[k - 1] != v) out[k++] = v;
    }
    while (i < an) {
        uint32_t v = a[i++];
        if (k == 0 || out[k - 1] != v) out[k++] = v;
    }
    while (j < bn) {
        uint32_t v = b[j++];
        if (k == 0 || out[k - 1] != v) out[k++] = v;
    }
    return k;
}

// Full chunked driver exercising zm_postings_diff against scalar reference
static size_t run_diff_full(const uint32_t *a, size_t an, const uint32_t *b, size_t bn, uint32_t *out,
                            struct guarded *ga, struct guarded *gb, struct guarded *go, struct guarded *gc,
                            int edge_mode, size_t unalign) {
    size_t ai = 0, bi = 0, written = 0;
    while (an - ai >= 4 && bn - bi >= 4) {
        size_t n = an - ai;
        if (bn - bi < n) n = bn - bi;
        if (n > 1024) n = 1024;
        n &= ~(size_t)3;
        size_t bytes = n * 4;
        // Place exact spans against left or right guard page (with optional unaligned offset)
        size_t off = (edge_mode == 1 && bytes + unalign <= 4096) ? unalign : 0;
        unsigned char *pa = (edge_mode == 0) ? (ga->end - bytes) : (ga->begin + off);
        unsigned char *pb = (edge_mode == 0) ? (gb->end - bytes) : (gb->begin + off);
        unsigned char *po = (edge_mode == 0) ? (go->end - bytes) : (go->begin + off);
        unsigned char *pc = (edge_mode == 0) ? (gc->end - 8) : (gc->begin + off);
        if (edge_mode == 0 && bytes < 4096) po[-1] = 0xA5;
        memcpy(pa, a + ai, bytes);
        memcpy(pb, b + bi, bytes);
        memset(po, 0xCC, bytes);
        uint32_t cursors_in[2] = {0xdeadbeefu, 0xbeefdeadu};
        memcpy(pc, cursors_in, 8);
        size_t w = zm_postings_diff((const uint32_t *)pa, bytes, (const uint32_t *)pb, (uint32_t *)po, (uint32_t *)pc);
        if (edge_mode == 0 && bytes < 4096) assert(po[-1] == 0xA5);
        uint32_t cursors[2];
        memcpy(cursors, pc, 8);
        assert(w <= n && cursors[0] <= n && cursors[1] <= n);
        memcpy(out + written, po, w * 4);
        written += w;
        if (cursors[0] == 0 && cursors[1] == 0) {
            // Single wide a[ai..ai+4] spans entire b[bi..bi+n]: finish scalar for those 4
            uint32_t end_a = a[ai + 3];
            size_t b_end = bi;
            while (b_end < bn && b[b_end] <= end_a) b_end++;
            written += ref_diff_scalar(a + ai, 4, b + bi, b_end - bi, out + written);
            ai += 4;
            bi = b_end;
        } else {
            ai += cursors[0];
            bi += cursors[1];
        }
    }
    written += ref_diff_scalar(a + ai, an - ai, b + bi, bn - bi, out + written);
    return written;
}

// Full chunked driver exercising zm_postings_union against scalar reference
static size_t run_union_full(const uint32_t *a, size_t an, const uint32_t *b, size_t bn, uint32_t *out,
                             struct guarded *ga, struct guarded *gb, struct guarded *go, struct guarded *gs,
                             int edge_mode, size_t unalign) {
    if (an < 8 || bn < 8) {
        return ref_union_scalar(a, an, b, bn, out);
    }
    uint32_t x0 = a[0], y0 = b[0];
    uint32_t first = x0 < y0 ? x0 : y0;
    out[0] = first;
    size_t written = 1;
    size_t ai = (x0 <= y0) ? 1 : 0;
    size_t bi = (y0 <= x0) ? 1 : 0;
    uint32_t state[8] = {a[ai], a[ai + 1], a[ai + 2], a[ai + 3], first, 0, 0, 0};
    ai += 4;
    while (an - ai >= 4 && bn - bi >= 4) {
        size_t n = an - ai;
        if (bn - bi < n) n = bn - bi;
        if (n > 1024) n = 1024;
        n &= ~(size_t)3;
        size_t bytes = n * 4;
        size_t off = (edge_mode == 1 && bytes + unalign <= 4096) ? unalign : 0;
        unsigned char *pa = (edge_mode == 0) ? (ga->end - bytes) : (ga->begin + off);
        unsigned char *pb = (edge_mode == 0) ? (gb->end - bytes) : (gb->begin + off);
        unsigned char *po = (edge_mode == 0) ? (go->end - bytes) : (go->begin + off);
        unsigned char *ps = (edge_mode == 0) ? (gs->end - 32) : (gs->begin + off);
        if (edge_mode == 0 && bytes < 4096) po[-1] = 0x5A;
        memcpy(pa, a + ai, bytes);
        memcpy(pb, b + bi, bytes);
        memset(po, 0xCC, bytes);
        memcpy(ps, state, 32);
        size_t w = zm_postings_union((const uint32_t *)pa, bytes, (const uint32_t *)pb, (uint32_t *)po, (uint32_t *)ps);
        if (edge_mode == 0 && bytes < 4096) assert(po[-1] == 0x5A);
        memcpy(state, ps, 32);
        assert(w <= n && state[5] <= n && state[6] <= n);
        assert(state[5] > 0 || state[6] > 0);
        memcpy(out + written, po, w * 4);
        written += w;
        ai += state[5];
        bi += state[6];
    }
    uint32_t prev = state[4];
    uint32_t carry_dedup[4];
    size_t cn = 0;
    uint32_t last = prev;
    for (int i = 0; i < 4; i++) {
        if (state[i] > last) {
            carry_dedup[cn++] = state[i];
            last = state[i];
        }
    }
    const uint32_t *sa = a + ai, *sb = b + bi;
    size_t san = an - ai, sbn = bn - bi;
    if (san > sbn) {
        const uint32_t *tp = sa; sa = sb; sb = tp;
        size_t tn = san; san = sbn; sbn = tn;
    }
    size_t si = 0;
    while (si < san && sa[si] <= prev) si++;
    uint32_t small_buf[7];
    size_t sn = ref_union_scalar(carry_dedup, cn, sa + si, san - si, small_buf);
    size_t li = 0;
    while (li < sbn && sb[li] <= prev) li++;
    written += ref_union_scalar(small_buf, sn, sb + li, sbn - li, out + written);
    return written;
}

static void test_ascii_scan(void) {
    struct guarded g = guard_page();
    int cases = 0;
    // Right-edge guard page across ALL lengths 64..=4096
    for (size_t n = 64; n <= 4096; n++) {
        unsigned char *p = g.end - n;
        memset(p, 0x7f, n);
        assert(zm_ascii_scan(p, n) == 0);
        size_t probe[10] = {0, 1, 63, 64, 127, 128, 191, n / 2, n - 64, n - 1};
        for (int pi = 0; pi < 10; pi++) {
            size_t pos = probe[pi];
            if (pos >= n) continue;
            p[pos] = (uint8_t)(0x80u | ((pos + n) & 0x7fu));
            assert(zm_ascii_scan(p, n) != 0);
            p[pos] = 0x7f;
            cases++;
        }
    }
    // Left-edge guard page + unaligned starts + exhaustive every-byte check for 64..=260
    for (size_t n = 64; n <= 260; n++) {
        unsigned char *p = g.begin + (n & 7);
        memset(p, 0x20, n);
        assert(zm_ascii_scan(p, n) == 0);
        for (size_t pos = 0; pos < n; pos++) {
            p[pos] = 0x80;
            assert(zm_ascii_scan(p, n) != 0);
            p[pos] = 0x20;
            cases++;
        }
    }
    // Left-edge exact start (offset 0) for large sizes up to 4096
    size_t large[] = {64, 128, 129, 192, 193, 255, 256, 511, 512, 1023, 1024, 2047, 4095, 4096};
    for (size_t i = 0; i < sizeof(large) / sizeof(*large); i++) {
        size_t n = large[i];
        unsigned char *p = g.begin;
        memset(p, 0x7f, n);
        assert(zm_ascii_scan(p, n) == 0);
        p[0] = 0x80;
        assert(zm_ascii_scan(p, n) != 0);
        p[0] = 0x7f;
        p[n - 1] = 0xff;
        assert(zm_ascii_scan(p, n) != 0);
        p[n - 1] = 0x7f;
        cases += 3;
    }
    // Exhaustive all-256 byte values check at multiple positions
    {
        unsigned char *p = g.end - 319;
        memset(p, 0x41, 319);
        size_t pos_list[4] = {0, 64, 192, 318};
        for (int pi = 0; pi < 4; pi++) {
            for (int v = 0; v < 256; v++) {
                p[pos_list[pi]] = (unsigned char)v;
                uint64_t got = zm_ascii_scan(p, 319);
                assert((got != 0) == (v >= 128));
                cases++;
            }
            p[pos_list[pi]] = 0x41;
        }
    }
    release_page(g);
    printf("ascii_scan: %d guard-page vectors matched\n", cases);
}

static void test_postings_diff_and_union(void) {
    struct guarded ga = guard_page(), gb = guard_page(), go = guard_page(), gc = guard_page();
    int diff_cases = 0, union_cases = 0;

    // 1. Direct leaf boundary test for bytes = 0..=64 (including non-multiples of 16)
    for (size_t bytes = 0; bytes <= 64; bytes++) {
        unsigned char *pa = ga.end - bytes;
        unsigned char *pb = gb.end - bytes;
        unsigned char *po = go.end - bytes;
        unsigned char *pc = gc.end - 32;
        for (size_t i = 0; i < bytes / 4; i++) {
            uint32_t va = 0x7ffffff0u + (uint32_t)(i * 2);
            uint32_t vb = 0x7ffffff1u + (uint32_t)(i * 2);
            memcpy(pa + i * 4, &va, 4);
            memcpy(pb + i * 4, &vb, 4);
        }
        uint32_t cur[2] = {99, 99};
        memcpy(pc, cur, 8);
        size_t dw = zm_postings_diff((const uint32_t *)pa, bytes, (const uint32_t *)pb, (uint32_t *)po, (uint32_t *)pc);
        memcpy(cur, pc, 8);
        assert(dw <= bytes / 4 && cur[0] <= bytes / 4 && cur[1] <= bytes / 4);
        if (bytes < 16) assert(dw == 0 && cur[0] == 0 && cur[1] == 0);
        diff_cases++;

        uint32_t st[8] = {1, 2, 3, 4, 0, 99, 99, 0};
        memcpy(pc, st, 32);
        size_t uw = zm_postings_union((const uint32_t *)pa, bytes, (const uint32_t *)pb, (uint32_t *)po, (uint32_t *)pc);
        memcpy(st, pc, 32);
        assert(uw <= bytes / 4 && st[5] <= bytes / 4 && st[6] <= bytes / 4);
        if (bytes < 16) {
            assert(uw == 0 && st[5] == 0 && st[6] == 0);
            assert(st[0] == 1 && st[1] == 2 && st[2] == 3 && st[3] == 4 && st[4] == 0);
        }
        union_cases++;
    }

    // 2. Exhaustive differential tests across sizes, distributions, sign-bit boundary, 0 & UINT32_MAX, left/right edges
    static uint32_t a[2500], b[2500], got[5000], ref[5000];
    size_t sizes[] = {0, 1, 3, 4, 7, 8, 12, 15, 16, 17, 20, 31, 32, 33, 48, 63, 64, 65, 127, 128, 129, 256, 512, 1024, 1500};
    size_t nsizes = sizeof(sizes) / sizeof(*sizes);
    for (size_t si = 0; si < nsizes; si++) {
        size_t n = sizes[si];
        for (int mode = 0; mode < 7; mode++) {
            size_t an = n, bn = n;
            uint32_t base = (mode == 5) ? 0x7fffff00u : (mode == 6 ? (UINT32_MAX - (uint32_t)(n * 4 + 20)) : 0u);
            if (mode == 0) {
                // Disjoint interleaved
                uint32_t cur = base;
                size_t ai = 0, bi = 0;
                while (ai < an || bi < bn) {
                    cur += 1 + (uint32_t)(next_u64() % 3);
                    int pick_a = (ai == an) ? 0 : (bi == bn ? 1 : (int)(next_u64() & 1));
                    if (pick_a) a[ai++] = cur; else b[bi++] = cur;
                }
            } else if (mode == 1) {
                // 50% overlap
                uint32_t cur = base;
                size_t ai = 0, bi = 0;
                while (ai < an || bi < bn) {
                    cur += 1 + (uint32_t)(next_u64() % 3);
                    uint64_t r = next_u64() % 4;
                    if (ai < an && bi < bn) {
                        if (r < 2) { a[ai++] = cur; b[bi++] = cur; }
                        else if (r == 2) a[ai++] = cur;
                        else b[bi++] = cur;
                    } else if (ai < an) a[ai++] = cur;
                    else b[bi++] = cur;
                }
            } else if (mode == 2) {
                // Identical (a == b, including 0 at index 0)
                for (size_t i = 0; i < n; i++) a[i] = b[i] = base + (uint32_t)(i * 2);
            } else if (mode == 3) {
                // Completely separated: all a < all b, or all b < all a
                for (size_t i = 0; i < n; i++) {
                    if (si & 1) {
                        a[i] = base + (uint32_t)i;
                        b[i] = base + (uint32_t)(n + 10 + i);
                    } else {
                        b[i] = base + (uint32_t)i;
                        a[i] = base + (uint32_t)(n + 10 + i);
                    }
                }
            } else if (mode == 4) {
                // Pathological wide gap: a[0..4] spans entire b!
                bn = n;
                an = n;
                for (size_t i = 0; i < bn; i++) b[i] = 100u + (uint32_t)(i * 2);
                for (size_t i = 0; i < an; i++) {
                    if (i < 3) a[i] = (uint32_t)(i * 10);
                    else a[i] = 100000u + (uint32_t)(i * 3);
                }
            } else if (mode == 5) {
                // Crossing 0x7fffffff -> 0x80000000 with unequal lengths
                an = n;
                bn = (n * 3) / 4;
                for (size_t i = 0; i < an; i++) a[i] = base + (uint32_t)(i * 2);
                for (size_t i = 0; i < bn; i++) b[i] = base + (uint32_t)(i * 3);
            } else {
                // Near UINT32_MAX (last element == UINT32_MAX)
                for (size_t i = 0; i < an; i++) a[i] = (n > 0 && i == an - 1) ? UINT32_MAX : (base + (uint32_t)(i * 2));
                for (size_t i = 0; i < bn; i++) b[i] = (n > 0 && i == bn - 1) ? UINT32_MAX : (base + (uint32_t)(i * 2 + (i % 3 == 0 ? 0 : 1)));
            }

            int edge = (int)((si + (size_t)mode) & 1);
            size_t unalign = edge ? (1 + ((si + (size_t)mode) % 3)) : 0;

            // Verify postings_diff
            size_t rn = ref_diff_scalar(a, an, b, bn, ref);
            size_t gn = run_diff_full(a, an, b, bn, got, &ga, &gb, &go, &gc, edge, unalign);
            if (gn != rn || (rn > 0 && memcmp(got, ref, rn * 4) != 0)) {
                fprintf(stderr, "DIFF MISMATCH n=%zu mode=%d gn=%zu rn=%zu\n", n, mode, gn, rn);
                exit(1);
            }
            diff_cases++;

            // Verify postings_union
            size_t urn = ref_union_scalar(a, an, b, bn, ref);
            size_t ugn = run_union_full(a, an, b, bn, got, &ga, &gb, &go, &gc, edge, unalign);
            if (ugn != urn || (urn > 0 && memcmp(got, ref, urn * 4) != 0)) {
                fprintf(stderr, "UNION MISMATCH n=%zu mode=%d ugn=%zu urn=%zu\n", n, mode, ugn, urn);
                exit(1);
            }
            union_cases++;
        }
    }

    release_page(ga);
    release_page(gb);
    release_page(go);
    release_page(gc);
    printf("postings_diff: %d vectors matched, postings_union: %d vectors matched\n", diff_cases, union_cases);
}

int main(void) {
    test_ascii_scan();
    test_postings_diff_and_union();
    puts("all 3 v7 index leaves verified (guard-page, unaligned, sign-boundary, bit-exact)");
    return 0;
}

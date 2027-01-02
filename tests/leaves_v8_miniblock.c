// Dual-arch guard-page and edge-case verification host for v0.8.0 MIN2 MiniBlock
// byte-plane SIMD transpose / untranspose zerolang leaves.
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    ".balign 32\n.globl zm_transpose_u32\nzm_transpose_u32:\n.incbin \"transpose_u32.bin\"\n"
    ".balign 32\n.globl zm_untranspose_u32\nzm_untranspose_u32:\n.incbin \"untranspose_u32.bin\"\n"
    ".balign 32\n.globl zm_transpose_u64\nzm_transpose_u64:\n.incbin \"transpose_u64.bin\"\n"
    ".balign 32\n.globl zm_untranspose_u64\nzm_untranspose_u64:\n.incbin \"untranspose_u64.bin\"\n"
    ".popsection\n"
);

extern size_t zm_transpose_u32(
    const uint32_t *src,
    size_t count,
    uint8_t *p0,
    uint8_t *p1,
    uint8_t *p2,
    uint8_t *p3
);

extern size_t zm_untranspose_u32(
    uint32_t *dst,
    size_t count,
    const uint8_t *p0,
    const uint8_t *p1,
    const uint8_t *p2,
    const uint8_t *p3
);

extern size_t zm_transpose_u64(
    const uint64_t *src,
    size_t dst_bytes,
    uint8_t *dst,
    size_t stride,
    size_t count
);

extern size_t zm_untranspose_u64(
    uint64_t *dst,
    size_t src_bytes,
    const uint8_t *src,
    size_t stride,
    size_t count
);

static uint64_t rng_s = 0xd1b54a32d192ed03ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static struct guarded guard_region(size_t min_bytes) {
    size_t page = (size_t)sysconf(_SC_PAGESIZE);
    assert(page >= 4096);
    size_t body = ((min_bytes + page - 1) / page) * page;
    if (body == 0) body = page;
    unsigned char *addr = mmap(NULL, body + 2 * page, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    assert(addr != MAP_FAILED);
    assert(mprotect(addr + page, body, PROT_READ | PROT_WRITE) == 0);
    return (struct guarded){addr + page, addr + page + body};
}

static void release_region(struct guarded g) {
    size_t page = (size_t)sysconf(_SC_PAGESIZE);
    size_t body = (size_t)(g.end - g.begin);
    assert(munmap(g.begin - page, body + 2 * page) == 0);
}

static void ref_transpose_u32(const uint32_t *src, size_t n, uint8_t *p0, uint8_t *p1, uint8_t *p2, uint8_t *p3) {
    for (size_t i = 0; i < n; i++) {
        uint32_t v = src[i];
        p0[i] = (uint8_t)(v & 0xffu);
        p1[i] = (uint8_t)((v >> 8) & 0xffu);
        p2[i] = (uint8_t)((v >> 16) & 0xffu);
        p3[i] = (uint8_t)((v >> 24) & 0xffu);
    }
}

static void ref_untranspose_u32(uint32_t *dst, size_t n, const uint8_t *p0, const uint8_t *p1, const uint8_t *p2, const uint8_t *p3) {
    for (size_t i = 0; i < n; i++) {
        dst[i] = (uint32_t)p0[i]
               | ((uint32_t)p1[i] << 8)
               | ((uint32_t)p2[i] << 16)
               | ((uint32_t)p3[i] << 24);
    }
}

static void ref_transpose_u64(const uint64_t *src, size_t n, uint8_t *dst, size_t stride) {
    for (size_t i = 0; i < n; i++) {
        uint64_t v = src[i];
        for (size_t b = 0; b < 8; b++) {
            dst[b * stride + i] = (uint8_t)((v >> (b * 8)) & 0xffu);
        }
    }
}

static void ref_untranspose_u64(uint64_t *dst, size_t n, const uint8_t *src, size_t stride) {
    for (size_t i = 0; i < n; i++) {
        uint64_t v = 0;
        for (size_t b = 0; b < 8; b++) {
            v |= (uint64_t)src[b * stride + i] << (b * 8);
        }
        dst[i] = v;
    }
}

static const uint64_t SPECIAL_U64[] = {
    0x0000000000000000ULL, // +0.0
    0x8000000000000000ULL, // -0.0
    0x7ff0000000000002ULL, // Prometheus StaleNaN
    0x7ff8000000000000ULL, // canonical qNaN
    0xfff8000000000001ULL, // negative qNaN with payload
    0x7ff0000000000001ULL, // sNaN
    0x7ff0000000000000ULL, // +Inf
    0xfff0000000000000ULL, // -Inf
    0xffffffffffffffffULL, // all ones
    0x0123456789abcdefULL, // distinct bytes
    0xfedcba9876543210ULL,
    0x55aa55aa55aa55aaULL,
    0xaa55aa55aa55aa55ULL,
    0x00ff00ff00ff00ffULL,
    0xff00ff00ff00ff00ULL,
    0x3ff0000000000000ULL, // 1.0
};

static const uint32_t SPECIAL_U32[] = {
    0x00000000u, 0x00000001u, 0x000000ffu, 0x0000ff00u,
    0x00ff0000u, 0xff000000u, 0xffffffffu, 0x80000000u,
    0x7fffffffu, 0x01234567u, 0x89abcdefu, 0x55aa55aau,
    0xaa55aa55u, 0xdeadbeefu, 0xcafebabeu, 0x13579bdfu,
};

static void fill_u32(uint32_t *buf, size_t n, int mode) {
    for (size_t i = 0; i < n; i++) {
        if (mode == 0) {
            buf[i] = SPECIAL_U32[i % (sizeof(SPECIAL_U32) / sizeof(SPECIAL_U32[0]))];
        } else {
            buf[i] = (uint32_t)next_u64();
        }
    }
}

static void fill_u64(uint64_t *buf, size_t n, int mode) {
    for (size_t i = 0; i < n; i++) {
        if (mode == 0) {
            buf[i] = SPECIAL_U64[i % (sizeof(SPECIAL_U64) / sizeof(SPECIAL_U64[0]))];
        } else {
            buf[i] = next_u64();
        }
    }
}

static void test_u32_leaves(void) {
    struct guarded g_buf = guard_region(4096 * 4);
    struct guarded g_out = guard_region(4096 * 4);
    struct guarded gp[4];
    for (int b = 0; b < 4; b++) gp[b] = guard_page();

    static uint32_t src_host[4096];
    static uint32_t dst_ref[4096];
    static uint8_t p_ref[4][4096];

    static const size_t counts[] = {
        0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 25, 31, 32, 33, 63, 64, 65, 127, 128, 1024, 4096
    };
    static const size_t shifts[] = {0, 0, 1, 3, 7};

    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        size_t expected_done = n & ~(size_t)7;
        for (int mode = 0; mode < 2; mode++) {
            fill_u32(src_host, n, mode);
            ref_transpose_u32(src_host, n, p_ref[0], p_ref[1], p_ref[2], p_ref[3]);
            ref_untranspose_u32(dst_ref, expected_done, p_ref[0], p_ref[1], p_ref[2], p_ref[3]);

            for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                size_t sh = shifts[si];
                size_t buf_sz = n * 4;
                size_t page_sz = (size_t)(gp[0].end - gp[0].begin);
                size_t big_sz = (size_t)(g_buf.end - g_buf.begin);
                if (si > 0 && (n + sh > page_sz || buf_sz + sh > big_sz)) continue;

                // si == 0 tests exact right-edge guard page; si >= 1 tests left-edge + unaligned offsets.
                uint8_t *psrc = (si == 0) ? (g_buf.end - buf_sz) : (g_buf.begin + sh);
                uint8_t *pdst = (si == 0) ? (g_out.end - buf_sz) : (g_out.begin + sh);
                uint8_t *pp[4];
                for (int b = 0; b < 4; b++) {
                    pp[b] = (si == 0) ? (gp[b].end - n) : (gp[b].begin + sh);
                    if (n > 0) memset(pp[b], 0xa5, n);
                }
                if (buf_sz > 0) {
                    memcpy(psrc, src_host, buf_sz);
                    memset(pdst, 0x5a, buf_sz);
                }

                // 1. Test zm_transpose_u32
                size_t done = zm_transpose_u32((const uint32_t *)psrc, n, pp[0], pp[1], pp[2], pp[3]);
                assert(done == expected_done);
                for (int b = 0; b < 4; b++) {
                    if (done > 0) assert(memcmp(pp[b], p_ref[b], done) == 0);
                    for (size_t k = done; k < n; k++) {
                        assert(pp[b][k] == 0xa5);
                    }
                }

                // 2. Test zm_untranspose_u32 (round-trip from exact transposed planes)
                for (int b = 0; b < 4; b++) {
                    if (n > 0) memcpy(pp[b], p_ref[b], n);
                }
                size_t udone = zm_untranspose_u32((uint32_t *)pdst, n, pp[0], pp[1], pp[2], pp[3]);
                assert(udone == expected_done);
                if (udone > 0) {
                    assert(memcmp(pdst, dst_ref, udone * 4) == 0);
                    assert(memcmp(pdst, src_host, udone * 4) == 0);
                }
                for (size_t k = udone * 4; k < buf_sz; k++) {
                    assert(pdst[k] == 0x5a);
                }
            }
        }
    }

    for (int b = 0; b < 4; b++) release_page(gp[b]);
    release_region(g_buf);
    release_region(g_out);
}

static void test_u64_single_call(void) {
    struct guarded g_src = guard_page();
    struct guarded g_dst = guard_page();
    struct guarded g_planes = guard_region(8 * 256);
    size_t page_sz = (size_t)(g_src.end - g_src.begin);
    size_t p_cap = (size_t)(g_planes.end - g_planes.begin);

    uint64_t src_host[64];
    uint8_t planes_ref[8 * 256];

    static const size_t counts[] = {0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 25, 31, 32, 33, 47, 48, 56, 63, 64};
    static const size_t strides[] = {64, 65, 97, 200};
    static const size_t shifts[] = {0, 0, 1, 3, 7};

    for (size_t ci = 0; ci < sizeof(counts) / sizeof(counts[0]); ci++) {
        size_t n = counts[ci];
        size_t expected_done = n & ~(size_t)7;
        for (size_t sti = 0; sti < sizeof(strides) / sizeof(strides[0]); sti++) {
            size_t stride = strides[sti];
            // Exact remaining span from offset `val_off` to end of 8-plane buffer: 7*stride + n
            size_t exact_planes_bytes = (n == 0) ? 0 : (7 * stride + n);
            assert(exact_planes_bytes <= p_cap);

            for (int mode = 0; mode < 2; mode++) {
                memset(src_host, 0, sizeof(src_host));
                fill_u64(src_host, n, mode);
                memset(planes_ref, 0xcc, sizeof(planes_ref));
                ref_transpose_u64(src_host, n, planes_ref, stride);

                for (size_t si = 0; si < sizeof(shifts) / sizeof(shifts[0]); si++) {
                    size_t sh = shifts[si];
                    if (si > 0 && (512 + sh > page_sz || exact_planes_bytes + sh > p_cap)) continue;

                    // Contract declares 512B span for src/dst; also test exact done*8 against guard page!
                    uint8_t *psrc = (si == 0) ? (g_src.end - 512) : (g_src.begin + sh);
                    uint8_t *pdst = (si == 0) ? (g_dst.end - 512) : (g_dst.begin + sh);
                    uint8_t *pplanes = (si == 0) ? (g_planes.end - exact_planes_bytes) : (g_planes.begin + sh);

                    memset(psrc, 0x33, 512);
                    if (n > 0) memcpy(psrc, src_host, n * 8);
                    memset(pdst, 0x55, 512);
                    if (exact_planes_bytes > 0) memset(pplanes, 0xaa, exact_planes_bytes);

                    // 1. Test zm_transpose_u64 against exact right-edge guard page on planes!
                    size_t done = zm_transpose_u64((const uint64_t *)psrc, exact_planes_bytes, pplanes, stride, n);
                    assert(done == expected_done);
                    if (exact_planes_bytes > 0) {
                        for (size_t b = 0; b < 8; b++) {
                            if (done > 0) {
                                assert(memcmp(pplanes + b * stride, planes_ref + b * stride, done) == 0);
                            }
                            if (b < 7) {
                                for (size_t k = done; k < stride; k++) {
                                    assert(pplanes[b * stride + k] == 0xaa);
                                }
                            } else {
                                for (size_t k = done; k < n; k++) {
                                    assert(pplanes[b * stride + k] == 0xaa);
                                }
                            }
                        }
                    }

                    // 2. Test zm_untranspose_u64 against exact right-edge guard page on planes!
                    if (exact_planes_bytes > 0) memcpy(pplanes, planes_ref, exact_planes_bytes);
                    size_t udone = zm_untranspose_u64((uint64_t *)pdst, exact_planes_bytes, pplanes, stride, n);
                    assert(udone == expected_done);
                    if (udone > 0) {
                        assert(memcmp(pdst, src_host, udone * 8) == 0);
                    }
                    // Bytes beyond udone*8 up to 512 must NEVER be clobbered!
                    for (size_t k = udone * 8; k < 512; k++) {
                        assert(pdst[k] == 0x55);
                    }
                }
            }
        }
    }

    // Also prove exact right-edge on `src` / `dst` at `(n & ~7) * 8` (zero speculative over-read/write!)
    for (size_t n = 0; n <= 64; n++) {
        size_t done_exp = n & ~(size_t)7;
        size_t exact_buf = done_exp * 8;
        size_t stride = 64;
        size_t pbytes = 7 * stride + done_exp;
        fill_u64(src_host, n, 1);
        uint8_t *psrc = g_src.end - exact_buf;
        uint8_t *pdst = g_dst.end - exact_buf;
        uint8_t *pplanes = g_planes.end - pbytes;
        if (exact_buf > 0) memcpy(psrc, src_host, exact_buf);
        memset(pplanes, 0x77, pbytes);
        assert(zm_transpose_u64((const uint64_t *)psrc, pbytes, pplanes, stride, n) == done_exp);
        assert(zm_untranspose_u64((uint64_t *)pdst, pbytes, pplanes, stride, n) == done_exp);
        if (exact_buf > 0) assert(memcmp(pdst, src_host, exact_buf) == 0);
    }

    // Atomic truncation check: if planes_bytes is 1 byte short of covering plane 7 of the chunk,
    // zm_transpose_u64 must NOT partially write planes 0..6 of that chunk!
    {
        uint64_t in64[64];
        fill_u64(in64, 64, 0);
        uint8_t planes[8 * 100];
        memset(planes, 0xee, sizeof(planes));
        // Only enough for 16 elements (7*100 + 16 = 716), NOT 32 elements (7*100 + 32 = 732);
        // pass 731 -> 16-elem iter #1 writes [0..16), iter #2 sees 716 > 731-16=715 and stops,
        // then tail8 sees 716 <= 731-8=723 and writes [16..24)! Total = 24, and [24..32) untouched!
        size_t got = zm_transpose_u64(in64, 731, planes, 100, 32);
        assert(got == 24);
        for (size_t b = 0; b < 8; b++) {
            for (size_t k = 24; k < 32; k++) {
                assert(planes[b * 100 + k] == 0xee);
            }
        }
        // Pass 7*100 + 7 = 707 (1 byte short of even 8 elements) -> 0 processed, zero writes!
        memset(planes, 0xee, sizeof(planes));
        assert(zm_transpose_u64(in64, 707, planes, 100, 64) == 0);
        for (size_t k = 0; k < sizeof(planes); k++) assert(planes[k] == 0xee);
        uint64_t out64[64];
        memset(out64, 0xdd, sizeof(out64));
        assert(zm_untranspose_u64(out64, 707, planes, 100, 64) == 0);
        for (size_t k = 0; k < 64; k++) assert(out64[k] == 0xddddddddddddddddULL);
    }

    release_page(g_src);
    release_page(g_dst);
    release_region(g_planes);
}

static void test_u64_chunked_large(void) {
    // Test chunked multi-call transpose & untranspose up to 4096 elements + non-zero val_off!
    static const size_t sizes[] = {64, 128, 1024, 4096};
    static uint64_t src[4096];
    static uint64_t dst[4096];
    static uint8_t planes[8 * 4096];
    static uint8_t planes_ref[8 * 4096];

    for (size_t si = 0; si < sizeof(sizes) / sizeof(sizes[0]); si++) {
        size_t n = sizes[si];
        fill_u64(src, n, 1);
        for (size_t k = 0; k < 16 && k < n; k++) src[k] = SPECIAL_U64[k];
        ref_transpose_u64(src, n, planes_ref, n);
        memset(planes, 0x42, 8 * n);

        // Chunked transpose in 64-element blocks
        for (size_t off = 0; off < n; off += 64) {
            size_t ch = (n - off < 64) ? (n - off) : 64;
            size_t rem_bytes = 8 * n - off;
            size_t done = zm_transpose_u64(src + off, rem_bytes, planes + off, n, ch);
            assert(done == ch);
        }
        assert(memcmp(planes, planes_ref, 8 * n) == 0);

        // Chunked untranspose in 64-element blocks
        memset(dst, 0x99, n * 8);
        for (size_t off = 0; off < n; off += 64) {
            size_t ch = (n - off < 64) ? (n - off) : 64;
            size_t rem_bytes = 8 * n - off;
            size_t done = zm_untranspose_u64(dst + off, rem_bytes, planes + off, n, ch);
            assert(done == ch);
        }
        assert(memcmp(dst, src, n * 8) == 0);

        // Simulate MiniPageView random series slice reads at non-zero offsets (length 8..64)
        for (size_t off = 0; off + 24 <= n; off += 97) {
            size_t len = 8 + ((off / 97) % 57);
            if (off + len > n) len = n - off;
            uint64_t series_out[64];
            uint64_t series_ref[64];
            size_t rem_bytes = 8 * n - off;
            size_t done = zm_untranspose_u64(series_out, rem_bytes, planes + off, n, len);
            assert(done == (len & ~(size_t)7));
            ref_untranspose_u64(series_ref, done, planes + off, n);
            assert(memcmp(series_out, series_ref, done * 8) == 0);
            assert(memcmp(series_out, src + off, done * 8) == 0);
        }
    }
}

int main(void) {
    test_u32_leaves();
    test_u64_single_call();
    test_u64_chunked_large();
    printf("all 4 v8 miniblock leaves verified (guard-page + edge-exact + bit-exact)\n");
    return 0;
}

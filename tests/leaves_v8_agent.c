// Dual-arch guard-page and differential ABI verification for v8 ZeroAgent scanner leaves:
//   find_delim4, parse_u64_digits
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "leaf_bounds.h"

#define LEAF(name) ".balign 32\n.globl zm_" #name "\nzm_" #name ":\n.incbin \"" #name ".bin\"\n"
__asm__(
    ".pushsection .text.zm_leaf,\"ax\"\n"
    LEAF(find_delim4)
    LEAF(parse_u64_digits)
    ".popsection\n"
);

extern size_t zm_find_delim4(const uint8_t *bytes, size_t len, uint64_t delims_packed);
extern size_t zm_parse_u64_digits(const uint8_t *bytes, size_t len, uint64_t *out_val);

static uint64_t rng_s = 0xd1b54a32d192ed03ULL;
static uint64_t next_u64(void) {
    uint64_t x = rng_s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_s = x;
    return x;
}

static uint64_t pack4(uint8_t d0, uint8_t d1, uint8_t d2, uint8_t d3) {
    return (uint64_t)d0 | ((uint64_t)d1 << 8) | ((uint64_t)d2 << 16) | ((uint64_t)d3 << 24);
}

static size_t ref_find_delim4(const uint8_t *bytes, size_t len, uint64_t delims_packed) {
    uint8_t d0 = (uint8_t)(delims_packed & 0xffu);
    uint8_t d1 = (uint8_t)((delims_packed >> 8) & 0xffu);
    uint8_t d2 = (uint8_t)((delims_packed >> 16) & 0xffu);
    uint8_t d3 = (uint8_t)((delims_packed >> 24) & 0xffu);
    size_t done = len & ~(size_t)15;
    for (size_t i = 0; i < done; i++) {
        uint8_t b = bytes[i];
        if (b == d0 || b == d1 || b == d2 || b == d3) return i;
    }
    return done;
}

static size_t ref_parse_u64_digits(const uint8_t *bytes, size_t len, uint64_t *out_val) {
    size_t limit = len < 19 ? len : 19;
    uint64_t acc = 0;
    size_t i = 0;
    for (; i < limit; i++) {
        uint8_t d = (uint8_t)(bytes[i] - (uint8_t)'0');
        if (d > 9) break;
        acc = acc * 10ULL + (uint64_t)d;
    }
    *out_val = acc;
    return i;
}

static size_t find_delim4_full(const uint8_t *bytes, size_t len, uint64_t delims_packed) {
    uint8_t d0 = (uint8_t)(delims_packed & 0xffu);
    uint8_t d1 = (uint8_t)((delims_packed >> 8) & 0xffu);
    uint8_t d2 = (uint8_t)((delims_packed >> 16) & 0xffu);
    uint8_t d3 = (uint8_t)((delims_packed >> 24) & 0xffu);
    size_t pos = 0;
    while (len - pos >= 16) {
        size_t chunk = len - pos;
        if (chunk > 4096) chunk = 4096;
        size_t hit = zm_find_delim4(bytes + pos, chunk, delims_packed);
        size_t done = chunk & ~(size_t)15;
        assert(hit <= done);
        pos += hit;
        if (hit < done) return pos;
    }
    for (; pos < len; pos++) {
        uint8_t b = bytes[pos];
        if (b == d0 || b == d1 || b == d2 || b == d3) return pos;
    }
    return len;
}

static void test_find_delim4(void) {
    struct guarded g = guard_page();
    size_t cases = 0;

    // 1. Exact guard-page right-edge & left-edge for all lengths 0..=256 (no-match + tail-only delim)
    uint64_t d_std = pack4('\n', ' ', '\t', ';');
    for (size_t n = 0; n <= 256; n++) {
        size_t done = n & ~(size_t)15;
        // Right edge
        unsigned char *pr = g.end - n;
        if (n > 0) memset(pr, 'A', n);
        assert(zm_find_delim4(pr, n, d_std) == done);
        cases++;
        // Place a delimiter strictly in the <16 tail [done..n): must NOT match in SIMD prefix!
        if (n > done) {
            pr[done] = '\n';
            pr[n - 1] = ' ';
            assert(zm_find_delim4(pr, n, d_std) == done);
            cases++;
        }
        // Left edge
        unsigned char *pl = g.begin;
        if (n > 0) memset(pl, 'A', n);
        assert(zm_find_delim4(pl, n, d_std) == done);
        cases++;
    }

    // 2. Every offset 0..128 for each of the 4 delimiter slots (d0, d1, d2, d3), plus upper-32-bit garbage
    {
        uint8_t ds[4] = {'\n', ' ', '\t', ';'};
        uint64_t packed_hi = d_std | 0xdeadbeef00000000ULL;
        size_t lens[] = {128, 129, 143, 144, 192, 255, 256};
        for (size_t li = 0; li < sizeof(lens) / sizeof(*lens); li++) {
            size_t n = lens[li];
            unsigned char *p = (li & 1) ? (g.end - n) : (g.begin + (li * 7));
            memset(p, 'x', n);
            for (size_t pos = 0; pos < 128; pos++) {
                for (int slot = 0; slot < 4; slot++) {
                    p[pos] = ds[slot];
                    uint64_t arg = (slot & 1) ? packed_hi : d_std;
                    size_t got = zm_find_delim4(p, n, arg);
                    assert(got == pos);
                    p[pos] = 'x';
                    cases++;
                }
            }
        }
    }

    // 3. Multiple matches: MUST always return the FIRST (lowest) offset!
    {
        size_t n = 192;
        unsigned char *p = g.end - n;
        uint64_t dp = pack4('a', 'b', 'c', 'd');
        memset(p, '.', n);
        // Every byte matching -> 0
        memset(p, 'd', n);
        assert(zm_find_delim4(p, n, dp) == 0);
        cases++;

        // Pairwise across lanes, 16B boundaries, and 64B boundaries
        size_t anchors[] = {0, 1, 7, 14, 15, 16, 17, 31, 32, 47, 48, 62, 63, 64, 65, 79, 80, 127, 128, 175, 190, 191};
        size_t na = sizeof(anchors) / sizeof(*anchors);
        memset(p, '.', n);
        for (size_t i = 0; i < na; i++) {
            for (size_t j = i + 1; j < na; j++) {
                // Deliberately put slot 3 at earlier offset and slot 0 at later offset
                p[anchors[i]] = 'd';
                p[anchors[j]] = 'a';
                assert(zm_find_delim4(p, n, dp) == anchors[i]);
                p[anchors[i]] = '.';
                p[anchors[j]] = '.';
                cases++;
            }
        }
        // All 4 chunks inside 64B block simultaneously matching (v16, v17, v18, v19 / xmm4, xmm8, xmm9, xmm10)
        for (size_t base = 0; base <= 128; base += 64) {
            for (int mask = 1; mask < 16; mask++) {
                memset(p, '.', n);
                size_t expected = n;
                for (int c = 0; c < 4; c++) {
                    if (mask & (1 << c)) {
                        size_t pos = base + (size_t)c * 16 + (size_t)(15 - c * 3);
                        p[pos] = (uint8_t)('a' + (3 - c));
                        if (pos < expected) expected = pos;
                    }
                }
                assert(zm_find_delim4(p, n, dp) == expected);
                cases++;
            }
        }
    }

    // 4. Repeated delimiters & extreme byte values (0x00, 0x7f, 0x80, 0xff)
    {
        uint64_t rep_cases[] = {
            pack4('\n', '\n', '\n', '\n'),
            pack4(' ', '\t', '\t', '\t'),
            pack4('{', '{', '}', '}'),
            pack4(0x00, 0x00, 0x00, 0x00),
            pack4(0x7f, 0x7f, 0x7f, 0x7f),
            pack4(0x80, 0x80, 0x80, 0x80),
            pack4(0xff, 0xff, 0xff, 0xff),
            pack4(0x80, 0xc3, 0xe2, 0xff),
        };
        unsigned char *p = g.end - 144;
        for (size_t ri = 0; ri < sizeof(rep_cases) / sizeof(*rep_cases); ri++) {
            uint64_t dp = rep_cases[ri];
            uint8_t d0 = (uint8_t)(dp & 0xffu);
            uint8_t filler = (uint8_t)(d0 ^ 0x55u);
            memset(p, filler, 144);
            assert(zm_find_delim4(p, 144, dp) == 144);
            for (size_t pos = 0; pos < 144; pos++) {
                p[pos] = d0;
                assert(zm_find_delim4(p, 144, dp) == pos);
                p[pos] = filler;
                cases++;
            }
        }
    }

    // 5. High-bit UTF-8 / full 0x00..0xFF discrimination check
    {
        unsigned char *p = g.end - 256;
        for (int b = 0; b < 256; b++) p[b] = (uint8_t)b;
        for (int target = 0; target < 256; target++) {
            uint64_t dp = pack4((uint8_t)target, (uint8_t)target, (uint8_t)target, (uint8_t)target);
            assert(zm_find_delim4(p, 256, dp) == (size_t)target);
            cases++;
        }
        // High-bit filler with ASCII delimiters must return 256 (no false matches)
        for (size_t i = 0; i < 256; i++) p[i] = (uint8_t)(0x80u | (i & 0x7fu));
        assert(zm_find_delim4(p, 256, pack4('\n', ' ', '\t', '=')) == 256);
        p[197] = '=';
        assert(zm_find_delim4(p, 256, pack4('\n', ' ', '\t', '=')) == 197);
        cases += 2;
    }

    // 6. All buffer alignments 0..63 against left guard page & large sizes up to 4096 against right guard page
    {
        uint64_t dp = pack4('\n', ',', '=', '}');
        for (size_t align = 0; align < 64; align++) {
            size_t n = 160;
            unsigned char *p = g.begin + align;
            memset(p, 'z', n);
            assert(zm_find_delim4(p, n, dp) == 160);
            p[0] = '\n';
            assert(zm_find_delim4(p, n, dp) == 0);
            p[0] = 'z';
            p[63] = ',';
            assert(zm_find_delim4(p, n, dp) == 63);
            p[63] = 'z';
            p[64] = '=';
            assert(zm_find_delim4(p, n, dp) == 64);
            p[64] = 'z';
            p[159] = '}';
            assert(zm_find_delim4(p, n, dp) == 159);
            cases += 5;
        }
        size_t big[] = {64, 65, 127, 128, 256, 511, 512, 1024, 2048, 4095, 4096};
        for (size_t i = 0; i < sizeof(big) / sizeof(*big); i++) {
            size_t n = big[i];
            size_t done = n & ~(size_t)15;
            unsigned char *p = g.end - n;
            memset(p, 'M', n);
            assert(zm_find_delim4(p, n, dp) == done);
            p[done - 1] = '}';
            assert(zm_find_delim4(p, n, dp) == done - 1);
            p[0] = '\n';
            assert(zm_find_delim4(p, n, dp) == 0);
            cases += 3;
        }
    }

    // 7. Realistic Prometheus Text, Graphite, and InfluxDB line protocol chunks
    {
        const char *prom =
            "# HELP http_requests_total Total HTTP requests processed\n"
            "# TYPE http_requests_total counter\n"
            "http_requests_total{method=\"GET\",handler=\"/api/v1/query_range\",status=\"200\",cluster=\"prod-us-east-1\"} 1048576 1700000000123\n"
            "node_cpu_seconds_total{cpu=\"0\",mode=\"idle\",instance=\"10.0.1.42:9100\"} 987654.321 1700000000123\n";
        const char *graphite =
            "prod.us_east_1.web_frontend_01.http.response_time.p99 42.875 1700000000\n"
            "prod.us_east_1.web_frontend_01.cpu.usage_user 18.25 1700000000\n";
        const char *influx =
            "cpu,host=server-us-east-01,region=us-east,rack=r42 usage_user=34.2,usage_system=2.1,usage_idle=63.7 1700000000123456789\n"
            "mem,host=server-us-east-01,region=us-east used_percent=71.4,available=17179869184i 1700000000123456789\n";
        const char *samples[3] = {prom, graphite, influx};
        uint64_t delim_sets[3] = {
            pack4('\n', ' ', '{', '}'),
            pack4(' ', '\t', '\r', '\n'),
            pack4(' ', ',', '=', '\n'),
        };
        for (int si = 0; si < 3; si++) {
            size_t len = strlen(samples[si]);
            unsigned char *p = g.end - len;
            memcpy(p, samples[si], len);
            // Step through every delimiter occurrence and compare full scan + raw leaf against scalar ref
            size_t off = 0;
            while (off < len) {
                size_t rem = len - off;
                size_t raw_got = zm_find_delim4(p + off, rem, delim_sets[si]);
                size_t raw_ref = ref_find_delim4(p + off, rem, delim_sets[si]);
                assert(raw_got == raw_ref);
                size_t full_got = find_delim4_full(p + off, rem, delim_sets[si]);
                // Compute scalar full ref
                uint8_t d0 = (uint8_t)(delim_sets[si] & 0xffu);
                uint8_t d1 = (uint8_t)((delim_sets[si] >> 8) & 0xffu);
                uint8_t d2 = (uint8_t)((delim_sets[si] >> 16) & 0xffu);
                uint8_t d3 = (uint8_t)((delim_sets[si] >> 24) & 0xffu);
                size_t full_ref = 0;
                while (full_ref < rem) {
                    uint8_t b = p[off + full_ref];
                    if (b == d0 || b == d1 || b == d2 || b == d3) break;
                    full_ref++;
                }
                assert(full_got == full_ref);
                off += full_got + 1;
                cases++;
            }
        }
    }

    // 8. Randomized differential test across arbitrary lengths 0..=4096
    for (int iter = 0; iter < 1000; iter++) {
        size_t n = (size_t)(next_u64() % 4097);
        unsigned char *p = (iter & 1) ? (g.end - n) : (g.begin + (next_u64() % (4097 - n)));
        for (size_t i = 0; i < n; i++) p[i] = (uint8_t)(next_u64() & 0xffu);
        uint64_t dp = next_u64();
        size_t got = zm_find_delim4(p, n, dp);
        size_t ref = ref_find_delim4(p, n, dp);
        assert(got == ref);
        cases++;
    }

    release_page(g);
    printf("find_delim4: %zu guard-page vectors matched\n", cases);
}

static void check_parse(struct guarded *gi, struct guarded *go, const uint8_t *buf, size_t len, int right_edge, size_t align) {
    unsigned char *pi = right_edge ? (gi->end - len) : (gi->begin + align);
    if (len > 0) memcpy(pi, buf, len);
    unsigned char *po = right_edge ? (go->end - 8) : (go->begin + (align & 7));
    if (right_edge) po[-1] = 0xA5;
    uint64_t sentinel = 0xdeadbeefcafebabeULL;
    memcpy(po, &sentinel, 8);

    uint64_t ref_val = 0;
    size_t ref_n = ref_parse_u64_digits(buf, len, &ref_val);
    size_t got_n = zm_parse_u64_digits(pi, len, (uint64_t *)po);
    uint64_t got_val = 0;
    memcpy(&got_val, po, 8);

    if (right_edge) assert(po[-1] == 0xA5);
    if (got_n != ref_n || got_val != ref_val) {
        fprintf(stderr, "PARSE MISMATCH len=%zu got=(%zu, %llu) ref=(%zu, %llu)\n",
                len, got_n, (unsigned long long)got_val, ref_n, (unsigned long long)ref_val);
        exit(1);
    }
}

static void test_parse_u64_digits(void) {
    struct guarded gi = guard_page(), go = guard_page();
    size_t cases = 0;

    // 1. Empty input (len == 0) right against both guard edges
    {
        uint8_t dummy = '9';
        check_parse(&gi, &go, &dummy, 0, 1, 0);
        check_parse(&gi, &go, &dummy, 0, 0, 0);
        cases += 2;
    }

    // 2. Named cases: 0, single digits, 8/10/13/16/19/20 digits, timestamps, leading zeros, prefixes/suffixes
    const char *named[] = {
        "0", "1", "5", "9",
        "00", "01", "10", "42", "99",
        "0000000", "1234567",
        "00000000", "00000001", "10000000", "12345678", "87654321", "99999999",
        "000000000", "123456789",
        "1700000000", "1700000000\n", "1700000000 foo",
        "1700000000123", "1700000000123\n",
        "0000000000000000", "1700000000123456", "9999999999999999",
        "1700000000123456789", "1700000000123456789\n",
        "9999999999999999999", "0000000000000000000", "0000000000000000001",
        "18446744073709551615", "99999999999999999999999",
        "00000000000000000009",
        "/12345678", ":12345678", "-42", "+42", " 42", "abc",
        "123/4567890", "1234567/890", "12345678/90", "123456789012345/678",
        "1234567890123456/78", "123456789012345678/",
        "123:4567890", "1234567:890", "12345678:90", "123456789012345:678",
        "1234567890123456:78", "123456789012345678:",
    };
    for (size_t i = 0; i < sizeof(named) / sizeof(*named); i++) {
        size_t len = strlen(named[i]);
        check_parse(&gi, &go, (const uint8_t *)named[i], len, 1, 0);
        check_parse(&gi, &go, (const uint8_t *)named[i], len, 0, i % 16);
        cases += 2;
    }

    // 3. Exhaustive all-256 byte values at EVERY position 0..=19 inside a 24-byte digit buffer!
    //    Catches any SWAR carry/borrow/MSB bug across every single byte lane in chunk 1, chunk 2, and scalar tail.
    {
        uint8_t buf[24];
        for (size_t pos = 0; pos <= 19; pos++) {
            for (int v = 0; v < 256; v++) {
                for (size_t k = 0; k < 24; k++) buf[k] = (uint8_t)('0' + ((k + pos) % 10));
                buf[pos] = (uint8_t)v;
                check_parse(&gi, &go, buf, 24, 1, 0);
                check_parse(&gi, &go, buf, 19, 1, 0);
                if (pos < 16) check_parse(&gi, &go, buf, 16, 1, 0);
                if (pos < 8) check_parse(&gi, &go, buf, 8, 1, 0);
                cases += 2 + (pos < 16 ? 1 : 0) + (pos < 8 ? 1 : 0);
            }
        }
    }

    // 4. Special carry-trap patterns in 8-byte SWAR (0x00, 0x2f, 0x3a, 0x7f, 0x80, 0xb0, 0xb9, 0xff mixed with '0'/'9')
    {
        uint8_t specials[] = {0x00, 0x01, 0x2f, 0x30, 0x39, 0x3a, 0x7f, 0x80, 0x89, 0xa9, 0xb0, 0xb9, 0xba, 0xf0, 0xfe, 0xff};
        size_t ns = sizeof(specials);
        uint8_t buf[20];
        for (size_t i = 0; i < ns; i++) {
            for (size_t j = 0; j < ns; j++) {
                memset(buf, '9', 20);
                buf[0] = specials[i];
                buf[1] = specials[j];
                check_parse(&gi, &go, buf, 20, 1, 0);
                memset(buf, '9', 20);
                buf[6] = specials[i];
                buf[7] = specials[j];
                check_parse(&gi, &go, buf, 20, 1, 0);
                memset(buf, '9', 20);
                buf[8] = specials[i];
                buf[15] = specials[j];
                check_parse(&gi, &go, buf, 20, 1, 0);
                cases += 3;
            }
        }
    }

    // 5. All exact lengths 0..=64 + 128, 256, 4096 against right guard page & all alignments 0..15
    {
        uint8_t buf[4096];
        for (size_t i = 0; i < 4096; i++) buf[i] = (uint8_t)('0' + (i % 10));
        for (size_t len = 0; len <= 64; len++) {
            check_parse(&gi, &go, buf, len, 1, 0);
            check_parse(&gi, &go, buf, len, 0, len % 16);
            cases += 2;
        }
        size_t big[] = {128, 256, 1024, 4096};
        for (size_t i = 0; i < sizeof(big) / sizeof(*big); i++) {
            check_parse(&gi, &go, buf, big[i], 1, 0);
            check_parse(&gi, &go, buf, big[i], 0, 0);
            cases += 2;
        }
    }

    // 6. Randomized differential fuzz (5,000 vectors)
    {
        uint8_t buf[64];
        for (int iter = 0; iter < 5000; iter++) {
            size_t len = (size_t)(next_u64() % 48);
            size_t ndigits = (len > 0) ? (size_t)(next_u64() % (len + 1)) : 0;
            for (size_t i = 0; i < ndigits; i++) buf[i] = (uint8_t)('0' + (next_u64() % 10));
            for (size_t i = ndigits; i < len; i++) buf[i] = (uint8_t)(next_u64() & 0xffu);
            check_parse(&gi, &go, buf, len, iter & 1, (size_t)(next_u64() & 15));
            cases++;
        }
    }

    release_page(gi);
    release_page(go);
    printf("parse_u64_digits: %zu guard-page vectors matched\n", cases);
}

int main(void) {
    test_find_delim4();
    test_parse_u64_digits();
    puts("all 2 v8 agent scanner leaves verified (guard-page, unaligned, high-bit, SWAR, bit-exact)");
    return 0;
}

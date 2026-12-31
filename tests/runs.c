// Independent ABI checks. The untouched bytes around every output are canaries.
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(".pushsection .text.zm_leaf,\"ax\"\n"
        ".balign 32\n.globl head_run\nhead_run:\n.incbin \"head_run.bin\"\n"
        ".balign 32\n.globl replica_gather\nreplica_gather:\n.incbin \"replica_gather.bin\"\n"
        ".balign 32\n.globl indexed_expand\nindexed_expand:\n.incbin \"indexed_expand.bin\"\n"
        ".balign 32\n.globl query_gather\nquery_gather:\n.incbin \"query_gather.bin\"\n"
        ".balign 32\n.globl integer_check\ninteger_check:\n.incbin \"integer_check.bin\"\n"
        ".balign 32\n.globl fresh\nfresh:\n.incbin \"fresh.bin\"\n"
        ".balign 32\n.globl wal_gather\nwal_gather:\n.incbin \"wal_gather.bin\"\n"
        ".balign 32\n.globl column_gather\ncolumn_gather:\n.incbin \"column_gather.bin\"\n"
        ".balign 32\n.globl accumulate\naccumulate:\n.incbin \"accumulate.bin\"\n"
        ".balign 32\n.globl events\nevents:\n.incbin \"events.bin\"\n"
        ".balign 32\n.globl packed_flags\npacked_flags:\n.incbin \"packed_flags.bin\"\n"
        ".balign 32\n.globl packed_reduce\npacked_reduce:\n.incbin \"packed_reduce.bin\"\n"
        ".balign 32\n.globl packed_bins\npacked_bins:\n.incbin \"packed_bins.bin\"\n"
        ".popsection\n");
extern void head_run(void *, size_t, void *, const void *, const void *, void *);
extern uint64_t replica_gather(void *, size_t, const void *, const void *, const void *);
extern size_t indexed_expand(void *, size_t, const void *, size_t, const void *);
extern uint64_t query_gather(void *, size_t, const void *, const void *);
extern uint64_t integer_check(const void *, size_t, const void *);
extern uint64_t fresh(const void *, size_t, const void *);
extern uint64_t wal_gather(void *, size_t, const void *, void *);
extern uint64_t column_gather(void *, size_t, const void *, void *);
extern void accumulate(void *, size_t, const void *);
extern void events(const void *, size_t, void *, uint64_t);
extern void packed_flags(const void *, size_t, void *, size_t);
extern void packed_reduce(const void *, size_t, void *, size_t);
#ifdef __x86_64__
extern size_t packed_bins(const void *, size_t, void *, const void *, size_t, size_t);
static size_t run_bins(const void *src, size_t n, void *dest, const void *args,
                       size_t groups, size_t stride, size_t tail) {
    return packed_bins(src, n, dest, args, groups, stride | (tail << 8));
}
#else
extern size_t packed_bins(const void *, size_t, void *, const void *, size_t, size_t, size_t);
#define run_bins packed_bins
#endif

static uint64_t bits(double x) {
    uint64_t b;
    memcpy(&b, &x, 8);
    return b;
}

static void write_runs(void) {
    uint64_t words[204];
    for (int i = 0; i < 204; i++) words[i] = bits(32000.+i);
    int64_t prev[256][2] = {{0}}, now[2] = {1,1};
    for (int i = 0; i < 256; i++) {
        prev[i][0] = 1;
        assert(!fresh(prev, (i/4)*64+63, now));
        assert(fresh(prev, 4096, now));
        prev[i][0] = -9;
    }
    prev[255][1] = 1;
    assert(fresh(prev,4096,now));
    prev[255][1] = 0;
    now[0] = now[1] = INT64_MAX;
    prev[255][0] = INT64_MIN;
    assert(!fresh(prev,4096,now));
    prev[255][0] = INT64_MAX;
    assert(fresh(prev,4096,now));
    unsigned char rows[4120], ref[4120];
    struct guarded recent = guard_page();
    for (int n = 0; n <= 816; n++) {
        uint32_t links[206], want[206], header[] = {555,0,0,0, 43,44,45,46, 4,4,4,4};
        for (int j = 0; j < 206; j++) links[j] = want[j] = 180+j;
        memset(ref, 0x9a, sizeof ref);
        memcpy(rows, ref, sizeof ref);
        int start = 1+n%16;
        unsigned char *latest = recent.end-4*n, expected[3264];
        memset(latest-1, 0xe2, 4*n+1);
        memset(expected, 0xe2, 4*n);
        head_run(rows+start, n, links+1, words, header, latest);
        for (int i = 0; i < n/16*4; i++) {
            unsigned char *dst = ref+start+20*i;
            memcpy(dst, header, 8);
            memcpy(dst+8, words+i, 8);
            memcpy(dst+16, want+1+i, 4);
            want[1+i] = 43+i;
            memcpy(expected+16*i, header, 16);
        }
        assert(!memcmp(rows, ref, sizeof rows));
        assert(!memcmp(links, want, sizeof links));
        assert(latest[-1] == 0xe2 && !memcmp(latest,expected,4*n));
    }
    release_page(recent);
    struct guarded src = guard_page(), dest = guard_page(), args = guard_page();
    for (int wal = 0; wal < 2; wal++) {
        for (int n = 0; n <= (wal ? 800 : 1024); n++) {
            unsigned char input[4120];
            int count = n/32*4;
            uint64_t state[] = {99, wal ? 812 : 104, wal ? 1 : 10, wal ? 0 : 10,
                                words[0],words[0],0,0,123456};
            uint64_t mask[2] = {0};
            memset(input, 0x3b, sizeof input);
            memset(ref, 0x93, sizeof ref);
            memcpy(rows, ref, sizeof rows);
            for (int i = 0; i < count; i++) {
                uint64_t row[] = {0,99+i,812,words[i],(uint32_t)(i*13)};
                uint64_t point[] = {99+5*i,words[i],1,2};
                if (wal) memcpy(input+3+i*40, row, 40);
                else memcpy(input+3+i*32, point, 32);
                memcpy(ref+5+i*8, words+i, 8);
                mask[i%2] |= words[0]^words[i];
            }
            size_t span = (wal ? 5 : 4) * n;
            unsigned char *buf = src.end-span, *dst = dest.end-n, *params = args.end-64;
            memcpy(buf,input+3,span);
            memcpy(params,state,64);
            memset(dst-1,0x93,n+1);
            assert(!(wal ? wal_gather : column_gather)(dst,n,buf,params));
            assert(dst[-1] == 0x93 && !memcmp(dst,ref+5,n));
            assert(!memcmp(params,state,48) && !memcmp(params+48,mask,16));
            assert(!(wal ? wal_gather : column_gather)(rows+5,n,input+3,state));
            assert(!memcmp(rows, ref, sizeof rows));
            assert(!memcmp(state+6,mask,16) && state[8] == 123456);
            if (count) {
                input[3+(count-1)*(wal ? 40 : 32)+(wal ? 36 : 0)] ^= 1;
                assert((wal ? wal_gather : column_gather)(rows+5,n,input+3,state));
            }
        }
    }
    release_page(src);
    release_page(dest);
    release_page(args);
}

static void replica_runs(void) {
    struct guarded src = guard_page(), last = guard_page(), dest = guard_page();
    struct guarded args = guard_page();
    uint64_t spec[] = {711, (uint64_t)-7, 1, 0, (uint64_t)-7, (uint64_t)-7};
    unsigned char *state = args.end - sizeof spec;
    memcpy(state, spec, sizeof spec);
    for (size_t n = 0; n <= 800; n++) {
        unsigned char *input = src.end - 5*n, *prev = last.end - 2*n, *out = dest.end - n;
        size_t count = n/32*4;
        unsigned char expected[800];
        memset(expected, 0x57, n);
        memset(out-1, 0x57, n+1);
        memset(prev, 0x7f, 2*n);
        memset(input, 0x7f, 5*n);
        for (size_t i = 0; i < count; i++) {
            uint64_t bits = i%2 ? UINT64_C(0x7ff0000000000002) : UINT64_MAX-i;
            uint64_t row[] = {UINT64_MAX, 711+i, (uint64_t)-7, bits, UINT32_MAX-i};
            int64_t prior[] = {i%2 ? INT64_MIN : -8, 0};
            memcpy(input+i*40, row, sizeof row);
            memcpy(prev+i*16, prior, sizeof prior);
            memcpy(expected+i*8, &bits, 8);
        }
        assert(replica_gather(out,n,input,state,prev) == 0);
        assert(out[-1] == 0x57 && !memcmp(out,expected,n));
        assert(!memcmp(spec,state,sizeof spec));
        if (!count) continue;
        // Poison the last checked lane and leave the partial tail untouched.
        size_t k = count-1;
        unsigned char *bad[] = {input+40*k+8, input+40*k+12, input+40*k+16,
                                input+40*k+39, prev+16*k+8, prev+16*k+15};
        for (size_t i = 0; i < sizeof bad/sizeof *bad; i++) {
            *bad[i] ^= 1;
            assert(replica_gather(out,n,input,state,prev) == 1);
            *bad[i] ^= 1;
        }
        int64_t future = INT64_MAX;
        memcpy(prev+16*k, &future, 8);
        assert(replica_gather(out,n,input,state,prev) == 1);
        memcpy(prev+16*k, spec+1, 8);
        assert(replica_gather(out,n,input,state,prev) == 1);
        assert(out[-1] == 0x57 && !memcmp(out,expected,n));
    }
    release_page(src);
    release_page(last);
    release_page(dest);
    release_page(args);
}

static void indexed_runs(void) {
    struct guarded src = guard_page(), dst = guard_page(), args = guard_page();
    for (size_t n = 0; n <= 800; n++) {
        size_t width = 1 + n%8, offset = (n/8) % (9-width);
        uint64_t base = UINT64_C(0x7ff0000000000002);
        unsigned char *data = src.end-n-16, *out = dst.end-5*n;
        unsigned char *state = args.end-80, expected[4000];
        uint64_t params[] = {UINT64_MAX,UINT64_MAX,base,base,133,(uint64_t)-7,134,(uint64_t)-7,2,0};
        for (size_t i = 0; i < n+16; i++) data[i] = (unsigned char)(i*37+n);
        for (size_t i = 0; i < 2*width; i++)
            ((unsigned char *)params)[8*(i/width)+offset+i%width] = (unsigned char)i;
        memcpy(state, params, sizeof params);
        memset(out-1, 0xcd, 5*n+1);
        memset(expected, 0xcd, 5*n);
        for (size_t i = 0; i < n/16*2; i++) {
            uint64_t word = 0;
            memcpy((unsigned char *)&word+offset, data+width*i, width);
            uint64_t point[] = {0, 133+i, (uint64_t)-7, base^word, 0};
            memcpy(expected+40*i, point, 40);
        }
        assert(indexed_expand(out,n,data,2*width,state) == n/16*16);
        assert(out[-1] == 0xcd && !memcmp(expected,out,5*n));
        assert(!memcmp(params,state,sizeof params));
    }
    release_page(src);
    release_page(dst);
    release_page(args);
}

static void query_columns(void) {
    struct guarded src = guard_page(), dest = guard_page();
    int64_t params[] = {-200, -200, 3, 3};
    for (size_t n = 0; n <= 2048; n++) {
        unsigned char *pairs = src.end-2*n, *out = dest.end-n;
        unsigned char expected[2048];
        memset(expected, 0x47, n);
        memset(out-1, 0x47, n+1);
        memset(pairs, 0x47, 2*n);
        size_t count = n/32*4;
        for (size_t i = 0; i < count; i++) {
            uint64_t pair[] = {(uint64_t)(-197 + 3*(int64_t)i), UINT64_MAX-i};
            memcpy(pairs+16*i, pair, 16);
            memcpy(expected+8*i, pair+1, 8);
        }
        assert(!query_gather(out,n,pairs,params));
        assert(out[-1] == 0x47 && !memcmp(out,expected,n));
        if (!count) continue;
        int64_t t = -196 + 3*(int64_t)(count-1);
        memcpy(pairs+16*(count-1), &t, 8);
        assert(query_gather(out,n,pairs,params) == 1);
        memcpy(pairs, params, 8);
        assert(query_gather(out,n,pairs,params) == 3);
    }
    // Crossing the sign boundary is legal, but a wrap back to INT64_MIN
    // is an inversion even when modular subtraction gives the expected step.
    int64_t edge[] = {INT64_MAX-6, INT64_MAX-6, 3, 3};
    int64_t wrapped[] = {INT64_MAX-3,0, INT64_MAX,0, INT64_MIN+2,0, INT64_MIN+5,0};
    assert(query_gather(dest.end-32,32,wrapped,edge) == 2);
    uint64_t limit[] = {bits(4096.)<<1, bits(4096.)<<1};
    for (size_t n = 0; n <= 4096; n++) {
        unsigned char *p = src.end-n;
        size_t count = n/64*8;
        memset(p, 0xff, n);
        for (size_t i = 0; i < count; i++) {
            double v = (i%2 ? -4096. : 4096.);
            memcpy(p+8*i, &v, 8);
        }
        assert(!integer_check(p,n,limit));
        if (!count) continue;
        double bad[] = {4097., -4097., 0.5, -1.25, 0x1p64, -0., 0x1p-1074, __builtin_inf(), __builtin_nan("")};
        for (size_t i = 0; i < sizeof bad/sizeof *bad; i++) {
            memcpy(p+8*(count-1), bad+i, 8);
            assert(integer_check(p,n,limit) == 1);
        }
    }
    // Exercise every exponent and sign with the largest admissible limit
    // used by a 16-sample column. Compare against scalar arithmetic.
    limit[0] = limit[1] = bits(0x1p49)<<1;
    uint64_t words[8] = {0};
    for (uint64_t top = 0; top < 4096; top++) {
        for (uint64_t frac = 0; frac < 3; frac++) {
            uint64_t word = (top<<52) | (frac == 2 ? (UINT64_C(1)<<52)-1 : frac);
            double v;
            memcpy(&v, &word, 8);
            int valid = word != (UINT64_C(1)<<63) && __builtin_fabs(v) <= 0x1p49 && (double)(int64_t)v == v;
            words[top%8] = word;
            assert(integer_check(words,64,limit) == !valid);
            words[top%8] = 0;
        }
    }
    release_page(src);
    release_page(dest);
}

static void steps(void) {
    struct guarded input = guard_page(), output = guard_page();
    double values[257], slots[258][2], want[258][2];
    unsigned char bytes[258], expected[258];
    for (int i = 0; i < 257; i++)
        values[i] = (i%9 == 0 ? -0. : (i%9 == 1 ? 0. : (double)(i%7)-3.));
    for (int n = 0; n <= 2048; n++) {
        for (int equal = 0; equal < 2; equal++) {
            memset(expected,0x47,sizeof expected);
            memcpy(bytes, expected, sizeof bytes);
            for (int i = 0; i < n/64*8; i++)
                expected[1+i] = -(equal ? values[i] == values[i+1] : values[i] > values[i+1]);
            events(values, n, bytes+1, equal);
            assert(!memcmp(bytes, expected, sizeof bytes));
            memcpy(input.end-n-8, values, n+8);
            memset(output.end-256, 0x47, 256);
            events(input.end-n-8, n, output.end-256, equal);
            assert(!memcmp(output.end-256, expected+1, 256));
        }
        for (int i = 0; i < 258; i++) {
            slots[i][0] = (i%3 ? 1e25 : -0.25);
            slots[i][1] = (double)(i%5);
        }
        memcpy(want,slots,sizeof slots);
        for (int i = 0; i < n/16*2; i++) {
            double a = want[i+1][0], b = values[i], t = a+b;
            want[i+1][1] += __builtin_fabs(a) >= __builtin_fabs(b) ? (a-t)+b : (b-t)+a;
            want[i+1][0] = t;
        }
        memcpy(input.end-n, values, n);
        memcpy(output.end-2*n, slots+1, 2*n);
        accumulate(output.end-2*n, n, input.end-n);
        assert(!memcmp(output.end-2*n, want+1, 2*n));
        accumulate(slots+1, n, values);
        assert(!memcmp(slots, want, sizeof slots));
    }
    release_page(output);
    release_page(input);
}

static void packed(void) {
    struct guarded input = guard_page(), state = guard_page();
    unsigned char src[4120] = {0};
    for (int width = 1; width <= 4; width++) {
        int off = width == 4 ? 4 : 5;
        uint64_t base = bits(65536.);
        for (int i = 0; i < 1020; i++) {
            uint64_t delta = bits(65536.+16.*(i%193))^base;
            memcpy(src+1+width*i, (unsigned char *)&delta+off, width);
        }
        for (int n = 0; n <= 4080; n++) {
            uint64_t st[16] = {0}, stats[12] = {0};
            unsigned char *m = (unsigned char *)st;
            memset(m, 255, 32);
            for (int i = 0; i < 4; i++)
                for (int j = 0; j < width; j++) m[8*i+off+j] = i*width+j;
            st[4] = st[5] = st[6] = st[7] = base;
            st[8] = st[9] = bits(1e12)<<1;
            memcpy(stats,st,48);
            stats[6] = stats[7] = bits(1.e15);
            unsigned char *data = input.end-n-16;
            memcpy(data, src+1, n+16);
            memcpy(state.end-128, st, 128);
            packed_flags(data, n, state.end-128, 4*width);
            memcpy(st, state.end-128, 128);
            memcpy(state.end-96, stats, 96);
            packed_reduce(data, n, state.end-96, 4*width);
            memcpy(stats, state.end-96, 96);
            int count = n/16*4;
            for (int j = 0; j < 2; j++) {
                double lo = 1.e15, hi = 0., sum = 0.;
                for (int i = j; i < count; i += 2) {
                    double f = 65536.+16.*(i%193);
                    if (f < lo) lo = f;
                    if (f > hi) hi = f;
                    sum += f;
                }
                assert(!st[10+j] && !st[14+j]);
                assert(st[6+j] == (count ? bits(65536.+16.*((count-2+j)%193)) : base));
                assert(stats[6+j] == bits(lo) && stats[8+j] == bits(hi) && stats[10+j] == bits(sum));
            }
            assert((st[12] || st[13]) == (count > 193));
        }
    }
    release_page(state);
    release_page(input);
}

// A single changed lane tests both edges of the unsigned comparison and the
// sign/exponent boundary. Exceptional columns always return to the scalar path.
static void packed_exponents(void) {
    const uint64_t base = bits(8.);
    uint64_t initial[16] = {0};
    memset(initial, 255, 32);
    for (int j = 0; j < 4; j++)
        for (int k = 0; k < 4; k++)
            ((unsigned char *)initial)[8*j+4+k] = 4*j+k;
    initial[4] = initial[5] = initial[6] = initial[7] = base;
    initial[8] = initial[9] = bits(0x1p49)<<1;
    for (uint64_t top = 0; top < 4096; top++) {
        int special = (top & 2047) == 0 || (top & 2047) == 2047;
        for (int frac = 0; frac < 2; frac++) {
            uint64_t word = (top<<52) | ((uint64_t)frac<<32);
            double f;
            memcpy(&f, &word, 8);
            for (int i = 0; i < 4; i++) {
                uint32_t src[8] = {0};
                src[i] = (word^base)>>32;
                uint64_t st[16];
                memcpy(st, initial, sizeof st);
                packed_flags(src, 16, st, 16);
                assert(!memcmp(st, initial, 48) && !memcmp(st+8, initial+8, 16));
                for (int j = 0; j < 2; j++) {
                    assert(st[6+j] == (i == j+2 ? word : base));
                    assert(!!st[10+j] == (special && i%2 == j));
                    int down = (base > word && i%2 == j) ||
                               (word > base && i < 3 && (i+1)%2 == j);
                    assert(!!st[12+j] == down);
                    if (!special) {
                        int exact = __builtin_fabs(f) <= 0x1p49 && (double)(int64_t)f == f;
                        assert(!!st[14+j] == (!exact && i%2 == j));
                    }
                }
            }
        }
    }
}

static void bins(void) {
    struct guarded input = guard_page(), args = guard_page(), output = guard_page();
    unsigned char src[4096] = {0}, expected[2112];
    uint64_t params[18] = {0};
    unsigned char *m = (unsigned char *)params;
    uint64_t base = bits(65536.);
    memset(m, 255, 32);
    for (int j = 0; j < 4; j++)
        for (int b = 0; b < 4; b++) m[j*8+4+b] = j*4+b;
    params[4] = params[5] = base;
    params[14] = params[15] = bits(__builtin_inf());
    params[16] = params[17] = bits(-__builtin_inf());
    for (int i = 0; i < 1020; i++) {
        uint64_t delta = bits(65536.+(i%193))^base;
        memcpy(src+4*i, (unsigned char *)&delta+4, 4);
    }
    for (int step = 1; step <= 1020; step++) {
        int tail = (step-1)%4+1;
        for (int j = 0; j < 4; j++) {
            params[6+j] = params[j < tail ? j : 0];
            params[10+j] = base;
        }
        int count = 1020/step > 42 ? 42 : 1020/step;
        memset(expected, 0x5a, sizeof expected);
        unsigned char *out = output.end-sizeof expected;
        memcpy(out, expected, sizeof expected);
        for (int i = 0; i < count; i++) {
            double r[] = {1.e15,1.e15,0,0,0,0};
            for (int k = 0; k < (step+3)/4*4; k++) {
                int index = i*step + (k >= step ? step-tail : k);
                double x = 65536.+(index%193);
                int j = k%2;
                if (x < r[j]) r[j] = x;
                if (x > r[2+j]) r[2+j] = x;
                r[4+j] += x;
            }
            memcpy(expected+48*i, r, sizeof r);
        }
        int n = count*step*4;
        memcpy(input.end-n-16, src, n+16);
        memcpy(args.end-sizeof params, params, sizeof params);
        assert(run_bins(input.end-n-16,n,out,args.end-sizeof params,(step+3)/4,16,tail*4) == count*48);
        assert(!memcmp(out,expected,sizeof expected));
    }
    release_page(output);
    release_page(args);
    release_page(input);
}


int main(void) {
    write_runs();
    replica_runs();
#ifdef __x86_64__
    if (!__builtin_cpu_supports("ssse3"))
        puts("indexed_expand skipped: CPU lacks SSSE3");
    else
#endif
        indexed_runs();
    query_columns();
    steps();
#ifdef __x86_64__
    if (!__builtin_cpu_supports("ssse3")) {
        puts("Packed column scans skipped: CPU lacks SSSE3");
        return 0;
    }
#endif
    packed();
    packed_exponents();
    bins();
    puts("Supported run and query leaves matched scalar, guard-page and canary checks");
    return 0;
}

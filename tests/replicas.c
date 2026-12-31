// The kernels operate on ABI spans exactly abutting an inaccessible page.
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "leaf_bounds.h"

#define LEAF(name) ".balign 32\n.globl " #name "\n" #name ":\n.incbin \"" #name ".bin\"\n"
__asm__(".pushsection .text.zm_leaf,\"ax\"\n"
        LEAF(zip_times) LEAF(vote) LEAF(intervals) LEAF(rw_samples) LEAF(route) LEAF(intersect)
        LEAF(rendezvous) LEAF(timestamp_dedup) LEAF(replica_compare) LEAF(interval_coverage)
        LEAF(histogram_merge) LEAF(block_diff) LEAF(archive_filter)
        ".popsection\n");
extern uint64_t zip_times(const void *, size_t, const void *, void *);
extern uint64_t vote(const void *, size_t, const void *, const void *, void *);
extern void intervals(const void *, size_t, void *);
extern uint64_t rw_samples(const void *, void *, const void *);
extern void route(void *, size_t, const void *, const void *);
extern size_t intersect(const void *, size_t, const void *, void *);
extern void rendezvous(void *, size_t);
extern void timestamp_dedup(const void *, size_t, void *);
extern uint64_t replica_compare(const void *, size_t, const void *);
extern uint64_t interval_coverage(const void *, size_t, const void *);
extern uint64_t histogram_merge(void *, size_t, const void *);
extern uint64_t block_diff(const void *, size_t, const void *);
extern uint64_t archive_filter(const void *, size_t, const void *);
typedef struct { uint64_t t, v; } pair;

static void merge_pairs(struct guarded *p) {
    for (size_t n=0; n<=256; n++) {
        size_t bytes=16*n;
        pair *a=(pair *)(p[0].end-bytes), *b=(pair *)(p[1].end-bytes);
        pair *c=(pair *)(p[2].end-bytes), *d=(pair *)(p[3].end-bytes);
        for (size_t j=0; j<n; j++) {
            a[j]=(pair){2*j-111, UINT64_C(0x7ff0000000000002)};
            b[j]=c[j]=a[j];
            c[j].v=UINT64_C(0x8000000000000000);
        }
        assert(!vote(a, bytes, b, c, d));
        assert(!memcmp(a,d,bytes));
        if (n) {
            b[n-1].v=0;
            assert(vote(a,bytes,b,c,d));
            assert(zip_times(a,bytes,b,d));
        }
        for (size_t j=0; j<n; j++) {
            b[j].t++;
            b[j].v=j;
        }
        assert(!zip_times(a, bytes, b, d));
        for (size_t j=0; j<n; j++) {
            pair want=j%2 ? b[j/2] : a[j/2];
            assert(want.t==d[j].t && want.v==d[j].v);
        }
    }
}

static void select_intervals(struct guarded *p) {
    pair *state=(pair *)(p[1].end-16);
    for (size_t n=0; n<=64; n++) {
        pair *a=(pair *)(p[0].end-n*16);
        *state=(pair){UINT64_C(1)<<63,UINT64_MAX};
        uint64_t end=state->t, mask=0;
        for (size_t j=0; j<n; j++) {
            a[j]=(pair){state->t+j, state->t+j+2};
            if (a[j].t>=end) {
                mask|=UINT64_C(1)<<j;
                end=a[j].v;
            }
        }
        intervals(a,n*16,state);
        assert(state->t==end && state->v==mask);
    }
}

static void decode_wire(struct guarded *p) {
    unsigned char *src=p[0].end-144;
    uint64_t *out=(uint64_t *)(p[1].end-320), *key=(uint64_t *)(p[2].end-16);
    key[0]=0x1122334455667788;
    key[1]=0x99aabbccddeeff00;
    const uint64_t first=1741234567890;
    for (int i=0; i<8; i++) {
        unsigned char *row=src+18*i;
        row[0]=18; row[1]=16; row[2]=9;
        uint64_t bits=UINT64_C(0x7ff0000000000000)+i;
        memcpy(row+3,&bits,8);
        row[11]=16;
        uint64_t ts=first+i;
        for (int j=0;j<6;j++, ts>>=7)
            row[12+j]=(unsigned char)((ts&127)|(j==5 ? 0 : 128));
    }
    assert(!rw_samples(src,out,key));
    for (int i=0;i<8;i++) {
        uint64_t *r=out+5*i;
        assert(r[0]==key[0] && r[1]==key[1] && r[2]==first+i);
        assert(r[3]==UINT64_C(0x7ff0000000000000)+i && !r[4]);
    }
    for (int i=143; i>=0; i--) {
        if (i%18>=3 && i%18<=10) continue;
        src[i]^=128;
        assert(rw_samples(src,out,key));
        src[i]^=128;
    }
}

static void route_bounds(struct guarded *p) {
    uint64_t *lanes=(uint64_t *)(p[0].end-256);
    unsigned char *keys=p[1].end-4096;
    uint64_t *mix=(uint64_t *)(p[2].end-152);
    memset(keys,0x99,4096);
    memset(mix,0xff,152);
    mix[18]=15;
    for (size_t n=1; n<=32; n++) {
        for(int i=0; i<32; i++) lanes[i]=128;
        route(lanes,128*(n-1),keys,mix);
        for(size_t i=0;i<32;i++)
            assert(i<n ? lanes[i]<16 : lanes[i]==128);
    }
}

static void intersection(struct guarded *p) {
    for (size_t bytes=0; bytes<=512; bytes++) {
        unsigned char *a=p[0].end-bytes, *b=p[1].end-bytes, *dst=p[2].end-bytes;
        unsigned char *ref=p[3].end-bytes;
        memset(dst-1,0xcc,bytes+1);
        memset(ref-1,0xcc,bytes+1);
        size_t count=0;
        for (uint32_t j=0; j<bytes/4; j++) {
            uint32_t x=0x7fffffc0u+2*j, y=x+(j%3!=1);
            memcpy(a+4*j,&x,4);
            memcpy(b+4*j,&y,4);
            if (x==y) memcpy(ref+4*count++,&x,4);
        }
        assert(intersect(a,bytes,b,dst)==count);
        assert(!memcmp(dst-1,ref-1,bytes+1));
        assert(intersect(a,bytes,a,dst)==bytes/4);
        assert(!memcmp(dst,a,bytes/4*4));
    }
}

static void distribution(struct guarded *p) {
    for (size_t n=0; n<=64; n++) {
        pair *lanes=(pair *)(p[0].end-n*sizeof(pair));
        for (size_t i=0; i<n; i++)
            lanes[i]=(pair){i%2 ? UINT64_MAX : UINT64_C(1)<<63, (i+1)<<32};
        rendezvous(lanes,n*sizeof(pair));
        for (size_t i=0; i<n; i++)
            assert(lanes[i].t==((i+1)<<32)-(i%2 ? UINT32_MAX : 0));
    }
    for (size_t n=0; n<=128; n++) {
        size_t bytes=n*32;
        pair *a=(pair *)(p[0].end-bytes), *b=(pair *)(p[1].end-bytes);
        pair *state=(pair *)(p[2].end-16);
        uint64_t mask=0;
        for (size_t i=0; i<n; i++) {
            b[2*i]=a[2*i]=(pair){i/3,UINT64_C(0x7ff0000000000002)};
            a[2*i+1]=(pair){0,0};
            b[2*i+1]=(pair){UINT64_MAX,UINT64_MAX};
            if (i<64 && i%3==0) mask|=UINT64_C(1)<<i;
        }
        if (n<=64) {
            *state=(pair){UINT64_MAX,0};
            timestamp_dedup(a,bytes,state);
            assert(state->v==mask && state->t==(n ? (n-1)/3 : UINT64_MAX));
        }
        assert(replica_compare(a,bytes,b));
        if (n) {
            b[2*n-2].v^=1;
            assert(!replica_compare(a,bytes,b));
        }
    }
}

static void coverage_and_repair(struct guarded *p) {
    uint64_t *required=(uint64_t *)(p[2].end-8);
    *required=3;
    for (size_t n=0; n<=512; n++) {
        size_t bytes=n*8;
        int64_t *a=(int64_t *)(p[0].end-bytes), *b=(int64_t *)(p[1].end-bytes);
        for (size_t i=0; i<n; i++) a[i]=3,b[i]=-1;
        assert(interval_coverage(a,bytes,required));
        if (n) {
            a[n-1]=2;
            assert(!interval_coverage(a,bytes,required));
            a[n-1]=3;
        }
        assert(histogram_merge(a,bytes,b));
        for (size_t i=0; i<n; i++) assert(a[i]==2);
        if (n) {
            a[n-1]=INT64_MIN;
            assert(!histogram_merge(a,bytes,b));
            assert(a[n-1]==INT64_MIN);
        }
    }
    for (size_t bytes=0; bytes<=4096; bytes+=16) {
        unsigned char *a=p[0].end-bytes, *b=p[1].end-bytes;
        if (bytes) {
            memset(a,0x77,bytes);
            memcpy(b,a,bytes);
        }
        assert(!block_diff(a,bytes,b));
        if (bytes) {
            b[bytes-1]^=1;
            assert(block_diff(a,bytes,b));
        }
    }
    for (size_t n=0; n<=128; n++) {
        size_t bytes=n*4;
        uint32_t *a=(uint32_t *)(p[0].end-bytes), *b=(uint32_t *)(p[1].end-bytes);
        for (size_t i=0; i<n; i++) a[i]=0x7fffffc0u+2*i,b[i]=a[i]+1;
        assert(!archive_filter(a,bytes,b));
        if (n) {
            b[n-1]=a[n-1];
            assert(archive_filter(a,bytes,b));
        }
    }
}

int main(void) {
    struct guarded p[4];
    for (int i=0;i<4;i++) p[i]=guard_page();
    merge_pairs(p);
    select_intervals(p);
    decode_wire(p);
    route_bounds(p);
    intersection(p);
    distribution(p);
    coverage_and_repair(p);
    for (int i=0;i<4;i++) release_page(p[i]);
    puts("replication, routing, coverage, histogram, archive and repair ABI passed");
}

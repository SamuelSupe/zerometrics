// A small independent host for the packed zerolang leaves. No code generation.
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <inttypes.h>
#include <string.h>
#include "leaf_bounds.h"

__asm__(".pushsection .text.zm_leaf,\"ax\"\n"
        ".balign 32\n.globl variation\nvariation:\n.incbin \"variation.bin\"\n"
        ".balign 32\n.globl first_stale\nfirst_stale:\n.incbin \"first_stale.bin\"\n"
        ".balign 32\n.globl affine\naffine:\n.incbin \"affine.bin\"\n"
        ".balign 32\n.globl expand\nexpand:\n.incbin \"expand.bin\"\n"
        ".balign 32\n.globl keydiff\nkeydiff:\n.incbin \"keydiff.bin\"\n"
        ".balign 32\n.globl minimum\nminimum:\n.incbin \"minimum.bin\"\n"
        ".balign 32\n.globl maximum\nmaximum:\n.incbin \"maximum.bin\"\n"
        ".balign 32\n.globl float_flags\nfloat_flags:\n.incbin \"float_flags.bin\"\n"
        ".balign 32\n.globl sum_exact\nsum_exact:\n.incbin \"sum_exact.bin\"\n"
        ".balign 32\n.globl zm_ascii\nzm_ascii:\n.incbin \"ascii.bin\"\n"
        ".balign 32\n.globl inversions\ninversions:\n.incbin \"inversions.bin\"\n"
        ".balign 32\n.globl value_inversions\nvalue_inversions:\n.incbin \"value_inversions.bin\"\n"
        ".balign 32\n.globl bucket_check\nbucket_check:\n.incbin \"bucket_check.bin\"\n"
        ".balign 32\n.globl zm_pack\nzm_pack:\n.incbin \"pack.bin\"\n"
        ".balign 32\n.globl zm_pack_wide\nzm_pack_wide:\n.incbin \"pack_wide.bin\"\n"
        ".balign 32\n.globl unpack\nunpack:\n.incbin \"unpack.bin\"\n"
        ".balign 32\n.globl unpack_values\nunpack_values:\n.incbin \"unpack_values.bin\"\n"
        ".popsection\n");
extern uint64_t variation(const uint64_t *, size_t);
extern size_t first_stale(const uint64_t *, size_t);
extern uint64_t affine(const void *, size_t);
extern void expand(void *, size_t);
extern uint64_t keydiff(const void *, const void *, size_t);
extern uint64_t minimum(const void *, size_t);
extern uint64_t maximum(const void *, size_t);
extern uint64_t float_flags(const void *, size_t);
extern uint64_t sum_exact(const void *, size_t);
extern uint64_t zm_ascii(const void *, size_t);
extern uint64_t inversions(const void *, size_t);
extern uint64_t value_inversions(const void *, size_t);
extern uint64_t bucket_check(const void *, const void *, size_t);
extern size_t zm_pack(void *, size_t, const void *, size_t, const void *);
extern size_t zm_pack_wide(void *, size_t, const void *, size_t, const void *);
extern size_t unpack(void *, size_t, const void *, size_t, const void *);
extern size_t unpack_values(void *, size_t, const void *, size_t, const void *);

static uint64_t data[512];
static unsigned char source[4096+64], actual[4096+64], expected[4096+64];
static int check_simd(int run, size_t n) {
    size_t start=16+(run&15);
    memcpy(source+start,data,sizeof data);
    uint64_t mask=0;
    for(size_t i=2;i<n/32;i++) {
        for(int j=0;j<2;j++) {
            mask|=(data[i*4+j]-data[(i-1)*4+j])^(data[4+j]-data[j]);
        }
    }
    if(affine(source+start,n)!=mask || memcmp(source+start,data,sizeof data))return 0;
    memcpy(actual,source,sizeof actual);
    memcpy(expected,source,sizeof expected);
    for(size_t i=1;i<n/16;i++) {
        for(int j=0;j<2;j++) {
            uint64_t val=data[j]+i*data[j+2];
            memcpy(expected+start+16*i+8*j,&val,8);
        }
    }
    expand(actual+start,n);
    return !memcmp(actual,expected,sizeof actual);
}
int main(void) {
    const uint64_t stale=UINT64_C(0x7ff0000000000002);
    uint64_t random=UINT64_C(0x9081726354);
    int cases=0;
    for(int run=0;run<20;run++) {
        unsigned width=(run%8)*8;
        for(size_t i=0;i<512;i++) {
            random^=random<<13; random^=random>>7; random^=random<<17;
            data[i]=UINT64_C(0x7ff8000000000000)^((random&255)<<width);
        }
        if(run<16)data[run*33]=stale;
        for(size_t n=0;n<=4096;n++){
            uint64_t mask=0;
            size_t first=n/8;
            for(size_t i=0;i<n/8;i++){
                mask|=data[i]^data[0];
                if(first==n/8 && data[i]==stale)first=i;
            }
            if(mask!=variation(data,n) || first*8!=first_stale(data,n)){
                fprintf(stderr,"disagreement run=%d n=%zu mask=%" PRIu64 " expected_offset=%zu\n",run,n,mask,first*8);
                return 1;
            }
            cases++;
        }
    }
    printf("%d scalar vectors matched\n",cases);
    cases=0;
    memset(source,0xa5,sizeof source);
    for(int run=0;run<20;run++) {
        for(size_t i=0;i<128;i++){
            data[i*4]=UINT64_MAX-73+i*7;
            data[i*4+1]=stale-i*UINT64_C(0xc0de030405060708);
            data[i*4+2]=i*i-1;
            data[i*4+3]=random^i;
        }
        if(run>1)data[4*(run*7%128)+(run&1)]^=UINT64_C(1)<<(run*11%64);
        for(size_t n=0;n<=4096;n++) {
            if(!check_simd(run,n)){
                fprintf(stderr,"SIMD mismatch run=%d n=%zu\n",run,n);
                return 1;
            }
            cases++;
        }
    }
    printf("%d SIMD vectors matched\n",cases);
    cases=0;
    for(size_t n=64;n<=257;n++) {
        for(size_t i=0;i<n;i++) {
            size_t a=i%16,b=17-(i%16);
            memcpy(actual+b,source+a,n);
            if(keydiff(source+a,actual+b,n) || keydiff(source+a,source+a,n))return 1;
            actual[b+i]^=(1u<<(i%8));
            if(!keydiff(source+a,actual+b,n))return 1;
            cases++;
        }
    }
    printf("%d key equality vectors matched\n",cases);
    struct guarded left=guard_page(), right=guard_page();
    for(size_t n=64;n<=4096;n++) {
        unsigned char *a=left.end-n, *b=right.end-n;
        memcpy(a,source,n);
        memcpy(b,a,n);
        assert(!keydiff(a,b,n));
        size_t positions[]={0,63,n/2,n-64,n-1};
        for(size_t p=0;p<sizeof positions/sizeof *positions;p++) {
            b[positions[p]]^=0x80;
            assert(keydiff(a,b,n));
            b[positions[p]]^=0x80;
        }
    }
    // Overlapping, distinct starts, with only the last byte different.
    memset(left.begin,0x1d,4096);
    assert(!keydiff(left.begin,left.begin+1,4095));
    left.begin[4095]=1;
    assert(keydiff(left.begin,left.begin+1,4095));
    memset(left.end-4096, 0, 4096);
    memset(right.end-4096, 0, 4096);
    for (size_t n = 0; n <= 4096; n++) {
        unsigned char *a = left.end-n, *b = right.end-n;
        assert(!inversions(a,n) && !value_inversions(a,n));
        assert(!bucket_check(a,b,n) && !bucket_check(a,a,n));
        if (64 <= n && n <= 192) {
            assert(zm_ascii(a,n) < 128);
            a[n-1] = 128;
            assert(zm_ascii(a,n) >= 128);
            a[n-1] = 0;
        }
    }
    release_page(left);
    release_page(right);
    puts("Key, ordering and histogram checks matched at protected page boundaries");
    cases=0;
    for (size_t pos=0;pos<512;pos++) {
        for (size_t i=0;i<512;i++) data[i]=UINT64_C(0x3ff0000000000000)+i;
        uint64_t edge[]={0,1,UINT64_C(0x000fffffffffffff),UINT64_C(0x0010000000000000),
                         UINT64_C(0x7fefffffffffffff),UINT64_C(0x7ff0000000000000),stale,UINT64_MAX};
        data[pos]=edge[pos%8]^((pos/8%2)<<63);
        size_t offset=pos%16;
        memcpy(source+offset,data,sizeof data);
        uint64_t want=0;
        for(size_t n=0;n<=sizeof data;n++) {
            if(n && n%64==0) for(size_t i=n/8-8;i<n/8;i++) {
                unsigned exp=(data[i]>>52)&2047;
                if(!exp || exp==2047) want|=1;
                if(i && data[i-1]>data[i]) want|=2;
            }
            if(float_flags(source+offset,n)!=want) {
                fprintf(stderr,"float flags mismatch pos=%zu n=%zu\n",pos,n);
                return 1;
            }
            cases++;
        }
    }
    printf("%d float classification vectors matched\n",cases);
    cases=0;
    for (int run=0;run<6;run++) {
        double values[512];
        for (int i=0;i<512;i++) {
            random^=random<<13; random^=random>>7; random^=random<<17;
            values[i]=run==0 ? i+1 : run==1 ? -i-1 : (double)(int32_t)random;
        }
        uint8_t *buf=source+run;
        memcpy(buf,values,sizeof values);
        double low=0, high=0, sum=0;
        for (size_t n=0;n<=sizeof values;n++) {
            if (n && n%64==0) {
                for (size_t i=n/8-8;i<n/8;i++) {
                    if (!i || values[i]<low) low=values[i];
                    if (!i || values[i]>high) high=values[i];
                    sum+=values[i];
                }
            }
            uint64_t a=minimum(buf,n),b=maximum(buf,n),s=sum_exact(buf,n);
            if (memcmp(&a,&low,8) || memcmp(&b,&high,8) || memcmp(&s,&sum,8)) return 1;
            cases++;
        }
        if (memcmp(buf,values,sizeof values)) return 1;
    }
    printf("%d min/max/sum vectors matched\n",cases);
    struct guarded values = guard_page();
    for (size_t n = 0; n <= 4096; n++) {
        unsigned char *p = values.end - n;
        memset(p,0x7f,n);
        for (size_t i = 0; i < n/64*8; i++) {
            double v = (double)(i+1);
            memcpy(p+8*i,&v,8);
        }
        double len = n/64*8, lo = len ? 1. : 0., total = len*(len+1)/2;
        uint64_t a = minimum(p,n), b = maximum(p,n), c = sum_exact(p,n);
        assert(!float_flags(p,n));
        assert(!memcmp(&a,&lo,8) && !memcmp(&b,&len,8) && !memcmp(&c,&total,8));
    }
    release_page(values);
    cases=0;
    memset(source,0xff,sizeof source);
    for(size_t n=64;n<=192;n++) {
        for(size_t i=0;i<n;i++) {
            unsigned char *region=source+1+(i%16);
            memset(region,0x7f,n);
            if(zm_ascii(region,n)>=128)return 1;
            region[i]=0x80;
            if(zm_ascii(region,n)<128)return 1;
            memset(region,0xff,n);
            cases++;
        }
    }
    printf("%d ASCII vectors matched\n",cases);
    cases=0;
    for(size_t pos=1;pos<=256;pos++) {
        size_t start=pos%16;
        for(size_t i=0;i<256;i++) {
            int64_t ts=(int64_t)(i/2)-63;
            if(i==0)ts=INT64_MIN;
            if(i==255 || i+1==pos)ts=INT64_MAX;
            if(i==pos)ts=INT64_MIN;
            memcpy(source+start+i*16,&ts,8);
        }
        for(size_t n=0;n<=4096;n++){
            uint64_t bad=inversions(source+start,n);
            if(bad!=(pos<n/64*4 ? UINT64_MAX : 0)) {
                fprintf(stderr,"inversions mismatch pos=%zu n=%zu\n",pos,n);
                return 1;
            }
            cases++;
        }
    }
    printf("%d timestamp vectors matched\n",cases);
    cases=0;
    for(size_t pos=1;pos<=256;pos++) {
        size_t start=pos%16;
        for(size_t i=0;i<256;i++) {
            uint64_t bits=(i/2)*(UINT64_C(1)<<57);
            if(i==255 || i+1==pos)bits=UINT64_MAX;
            if(i==pos)bits=0;
            memcpy(source+start+i*16+8,&bits,8);
        }
        for(size_t n=0;n<=4096;n++) {
            if((value_inversions(source+start,n)!=0)!=(pos<n/64*4)){
                fprintf(stderr,"value inversions mismatch pos=%zu n=%zu\n",pos,n);
                return 1;
            }
            cases++;
        }
    }
    printf("%d value vectors matched\n",cases);
    cases=0;
    for(size_t word=0;word<2;word++) {
        for(size_t pos=0;pos<257;pos++) {
            size_t a=pos%16,b=17-a;
            for(size_t j=0;j<256;j++) {
                uint64_t x[]={j-70,(j+1)*UINT64_C(1000000000)};
                uint64_t y[]={x[0],x[1]+j};
                if(j==pos)y[word]=x[word]-1;
                memcpy(source+a+16*j,x,16);
                memcpy(actual+b+16*j,y,16);
            }
            for(size_t n=0;n<=4096;n++) {
                if(bucket_check(source+a,actual+b,n)!=(pos<n/64*4)) {
                    fprintf(stderr,"histogram mismatch pos=%zu word=%zu n=%zu\n",pos,word,n);
                    return 1;
                }
                cases++;
            }
        }
    }
    printf("%d histogram vectors matched\n",cases);
#ifdef __x86_64__
    if (!__builtin_cpu_supports("ssse3")) {
        puts("XOR byte shuffles skipped: CPU lacks SSSE3");
        return 0;
    }
#endif
    struct guarded in=guard_page(), out=guard_page(), args=guard_page();
    cases=0;
    for(size_t i=0;i<sizeof source;i++)source[i]=(unsigned char)(i*197+3);
    for(size_t width=1;width<=6;width++) {
        const size_t group=width>4?2:4;
        for(size_t offset=0;offset+width<=8;offset++) {
            unsigned char params[33];
            memset(params,255,17);
            for(size_t i=0;i<group*width;i++)params[1+i]=8*(i/width)+offset+i%width;
            memcpy(params+17,&stale,8);
            memcpy(params+25,&stale,8);
            for(size_t n=0;n<=1024;n++) {
                size_t a=n%16,b=17-a,rows=n/16*group;
                memset(expected,0x59,sizeof expected);
                memset(actual,0x59,sizeof actual);
                for(size_t r=0;r<rows;r++) {
                    uint64_t bits;
                    memcpy(&bits,source+b+8*r,8);
                    bits^=stale;
                    memcpy(expected+a+r*width,(unsigned char*)&bits+offset,width);
                }
                if(rows)memset(expected+a+rows*width,0,16-group*width);
                // Repeat against exact contract spans. Padding from a nearby
                // allocation cannot hide an overread or a final wide store.
                size_t span = group == 4 ? 2*n : n;
                memcpy(in.end-span,source+b,span);
                memcpy(args.end-32,params+1,32);
                memset(out.end-n-16,0x59,n+16);
                size_t (*encode)(void *,size_t,const void *,size_t,const void *) = width>4?zm_pack_wide:zm_pack;
                assert(encode(out.end-n-16,n,in.end-span,group*width,args.end-32)==rows);
                assert(!memcmp(out.end-n-16,expected+a,n+16));
                size_t written=encode(actual+a,n,source+b,group*width,params+1);
                if(written!=rows||
                   memcmp(actual,expected,sizeof actual)){
                    fprintf(stderr,"pack mismatch width=%zu offset=%zu n=%zu\n",width,offset,n);
                    return 1;
                }
                cases++;
            }
        }
    }
    printf("%d packed vectors matched\n",cases);
    cases=0;
    const uint64_t t=UINT64_MAX-456,delta=113;
    for(size_t width=1;width<=4;width++) {
        for(size_t offset=0;offset+width<=8;offset++) {
            unsigned char params[81];
            memset(params,255,33);
            for(size_t j=0;j<4;j++){
                for(size_t b=0;b<width;b++)params[1+8*j+offset+b]=j*width+b;
            }
            uint64_t header[]={t,t+delta,2*delta,2*delta,stale,stale};
            memcpy(params+33,header,sizeof header);
            for(size_t n=0;n<=1024;n++){
                size_t a=n%16,b=17-a;
                memset(expected,0x59,sizeof expected);
                memset(actual,0x59,sizeof actual);
                size_t rows=n/16*4;
                for(size_t r=0;r<rows;r++) {
                    uint64_t bits=0;
                    memcpy((unsigned char*)&bits+offset,source+b+r*width,width);
                    uint64_t pair[]={t+r*delta,bits^stale};
                    memcpy(expected+a+r*16,pair,16);
                }
                memcpy(in.end-n-16,source+b,n+16);
                memcpy(args.end-80,params+1,80);
                memset(out.end-4*n,0x59,4*n);
                assert(unpack(out.end-4*n,n,in.end-n-16,4*width,args.end-80)==rows*16);
                assert(!memcmp(out.end-4*n,expected+a,4*n));
                size_t written=unpack(actual+a,n,source+b,4*width,params+1);
                if(written!=rows*16 || memcmp(actual,expected,sizeof actual)){
                    fprintf(stderr,"unpack mismatch n=%zu width=%zu offset=%zu written=%zu\n",n,width,offset,written);
                    return 1;
                }
                for(size_t r=0;r<rows;r++)
                    memcpy(expected+a+r*8,expected+a+r*16+8,8);
                memset(expected+a+rows*8,0x59,sizeof expected-a-rows*8);
                memset(actual,0x59,sizeof actual);
                unsigned char params_v[49];
                memcpy(params_v+1,params+1,32);
                memcpy(params_v+33,params+65,16);
                memcpy(args.end-48,params_v+1,48);
                memset(out.end-2*n,0x59,2*n);
                assert(unpack_values(out.end-2*n,n,in.end-n-16,4*width,args.end-48)==rows*8);
                assert(!memcmp(out.end-2*n,expected+a,2*n));
                written=unpack_values(actual+a,n,source+b,4*width,params_v+1);
                if(written!=rows*8 || memcmp(actual,expected,sizeof actual)){
                    fprintf(stderr,"value unpack mismatch n=%zu width=%zu offset=%zu written=%zu\n",n,width,offset,written);
                    return 1;
                }
                cases++;
            }
        }
    }
    release_page(in);
    release_page(out);
    release_page(args);
    printf("%d packed column vectors matched\n",cases);
    return 0;
}

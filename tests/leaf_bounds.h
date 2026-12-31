// ABI tests place the exact declared span against an inaccessible page.
// This catches a speculative full-width load even when its value is discarded.
#pragma once
#include <assert.h>
#include <stddef.h>
#include <sys/mman.h>
#include <unistd.h>

struct guarded {
    unsigned char *begin, *end;
};

static struct guarded guard_page(void) {
    long page = sysconf(_SC_PAGESIZE);
    assert(page >= 4096);
    unsigned char *addr = mmap(NULL, 3*page, PROT_NONE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
    assert(addr != MAP_FAILED);
    assert(mprotect(addr + page, page, PROT_READ|PROT_WRITE) == 0);
    return (struct guarded){addr + page, addr + 2*page};
}

static void release_page(struct guarded p) {
    size_t page = p.end - p.begin;
    assert(munmap(p.begin - page, 3*page) == 0);
}

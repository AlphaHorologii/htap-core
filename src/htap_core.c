/**
 * @file htap_core.c
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stdio.h>
#include <stdlib.h>
#include "htap_config.h"
#include "htap_core.h"

void
seed_generator(unsigned int seed)
{
    srand(seed);
}

void *
htap_alloc_aligned(size_t size)
{
    void *ret;
    int rv;

    rv = posix_memalign((void **)&ret, CACHE_LINE_SIZE, size);
    if (rv) {
        perror("[ERROR] htap_alloc_aligned() failed: out of memory");
        return NULL;
    }
    return ret;
}

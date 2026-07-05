/**
 * @file htap_core.c
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <sys/mman.h>
#include <unistd.h>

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

static int
row_store_overflow(uint64_t slots)
{
    size_t bytes;

    if (slots == 0)
        return 0;
    if (slots > (uint64_t)(SIZE_MAX / sizeof(row_t)))
        return 1;
    bytes = (size_t)slots * sizeof(row_t);
    if (bytes > (size_t)PTRDIFF_MAX)
        return 1;
    return 0;
}

int
htap_row_store_create(row_t **rows_out, size_t *map_bytes_out,
                      uint64_t max_slots, uint64_t init_slots)
{
    size_t map_bytes;
    size_t init_bytes;
    void *p;

    if (!rows_out || !map_bytes_out || init_slots > max_slots)
        return -1;
    if (row_store_overflow(max_slots))
        return -1;

    map_bytes = (size_t)max_slots * sizeof(row_t);
    init_bytes = (size_t)init_slots * sizeof(row_t);

    p = mmap(NULL, map_bytes, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED) {
        perror("[ERROR] htap_row_store_create mmap failed");
        return -1;
    }

    if (init_slots > 0) {
        if (mprotect(p, init_bytes, PROT_READ | PROT_WRITE) != 0) {
            perror("[ERROR] htap_row_store_create mprotect failed");
            munmap(p, map_bytes);
            return -1;
        }
    }

    *rows_out = (row_t *)p;
    *map_bytes_out = map_bytes;
    return 0;
}

htap_cap_err_t
htap_row_store_grow(row_t *rows, size_t map_bytes, uint64_t old_slots,
                    uint64_t new_slots, uint64_t max_slots)
{
    size_t new_bytes;

    if (!rows || new_slots <= old_slots)
        return HTAP_CAP_OK;
    if (new_slots > max_slots)
        return HTAP_CAP_FULL;
    if (row_store_overflow(new_slots))
        return HTAP_CAP_ERR;

    new_bytes = (size_t)new_slots * sizeof(row_t);
    if (new_bytes > map_bytes)
        return HTAP_CAP_FULL;

    if (mprotect(rows, new_bytes, PROT_READ | PROT_WRITE) != 0) {
        perror("[ERROR] htap_row_store_grow mprotect failed");
        return HTAP_CAP_ERR;
    }
    return HTAP_CAP_OK;
}

void
htap_row_store_destroy(row_t *rows, size_t map_bytes)
{
    if (rows && map_bytes > 0)
        munmap(rows, map_bytes);
}

uint64_t
relation_next_row_id_load(const relation_t *rel)
{
    if (!rel)
        return 0;
    return atomic_load_explicit(&rel->next_row_id, memory_order_relaxed);
}

void
relation_next_row_id_store(relation_t *rel, uint64_t value)
{
    if (!rel)
        return;
    atomic_store_explicit(&rel->next_row_id, value, memory_order_relaxed);
}

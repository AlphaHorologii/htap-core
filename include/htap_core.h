/**
 * @file htap_core.h
 * @brief Shared utilities for htap-core data generation.
 */
#ifndef HTAP_CORE_H
#define HTAP_CORE_H

#include <stddef.h>
#include <stdint.h>

#include "types.h"

#ifdef __cplusplus
extern "C" {
#endif

void seed_generator(unsigned int seed);

/** Cache-line aligned allocation. Returns NULL on failure. */
void *htap_alloc_aligned(size_t size);

/** ensure_capacity / row-store growth result. */
typedef enum htap_cap_err_t {
    HTAP_CAP_OK = 0,
    HTAP_CAP_FULL = 1, /**< map_max reached (noeviction: reject writes). */
    HTAP_CAP_ERR = -1
} htap_cap_err_t;

/**
 * mmap PROT_NONE reserve + mprotect initial commit (scheme B1).
 * @param max_slots  VA slot limit (map size = max_slots * sizeof(row_t)).
 * @param init_slots committed slots in [0, init_slots).
 */
int htap_row_store_create(row_t **rows_out, size_t *map_bytes_out,
                          uint64_t max_slots, uint64_t init_slots);

/** Grow committed slots to new_slots (<= max_slots); no user-space copy. */
htap_cap_err_t htap_row_store_grow(row_t *rows, size_t map_bytes,
                                 uint64_t old_slots, uint64_t new_slots,
                                 uint64_t max_slots);

void htap_row_store_destroy(row_t *rows, size_t map_bytes);

/** Lockless advisory scan upper bound for row_id. */
uint64_t relation_next_row_id_load(const relation_t *rel);

/** Store next_row_id (init or under txn mutex during alloc). */
void relation_next_row_id_store(relation_t *rel, uint64_t value);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_CORE_H */

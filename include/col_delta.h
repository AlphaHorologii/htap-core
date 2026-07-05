/**
 * @file col_delta.h
 * @brief Column-store delta log (row_id + write_op_t) independent of col_store.
 */
#ifndef HTAP_COL_DELTA_H
#define HTAP_COL_DELTA_H

#include <stddef.h>
#include <stdint.h>

#include "txn.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct col_delta_entry_t {
    uint64_t row_id;
    write_op_t op;
    uint64_t commit_ts;
} col_delta_entry_t;

typedef struct col_delta_t col_delta_t;

/** Per-entry callback for col_delta_foreach; return non-zero to stop. */
typedef int (*col_delta_fn_t)(const relation_t *rel, uint64_t row_id,
                              write_op_t op, void *ctx);

col_delta_t *col_delta_create(void);

/**
 * Reserve delta log + in_delta bitmap for row_id in [0, map_max).
 * Same mmap/mprotect scheme as row/column stores; idempotent if already
 * reserved at >= map_max. map_max==0 uses HTAP_ROW_MAP_MIN_SLOTS.
 */
int col_delta_reserve(col_delta_t *delta, uint64_t map_max);

void col_delta_destroy(col_delta_t *delta);
void col_delta_attach(relation_t *rel, col_delta_t *delta);

/**
 * Record committed writes affecting column-store overlay.
 * Prefix INSERT (row_id < seed_row_id_bound) is skipped; all other ops are logged.
 */
int col_delta_on_commit(relation_t *rel,
                        const col_delta_entry_t *entries, size_t n,
                        uint64_t commit_ts, uint64_t seed_row_id_bound);

int col_delta_contains(const relation_t *rel, uint64_t row_id);
int col_delta_foreach(const relation_t *rel, col_delta_fn_t fn, void *ctx);

/** Drop delta entries with row_id < bound (after prefix merge). */
int col_delta_drop_prefix(relation_t *rel, uint64_t bound);

/**
 * Copy live delta entries; caller must hold relation_txn_lock.
 * @param out malloc'd copy; caller frees.
 */
int col_delta_snapshot_copy(const relation_t *rel, col_delta_entry_t **out,
                            size_t *n_out);

/**
 * Remove snapshot entries marked merged; rebuild in_delta. Caller holds lock.
 * entry_merged[i] non-zero => drop snap entry i when row_id < seed_bound.
 */
int col_delta_apply_snapshot_merge(relation_t *rel,
                                   const col_delta_entry_t *snap, size_t snap_n,
                                   uint64_t seed_bound,
                                   const uint8_t *entry_merged);

size_t col_delta_count(const relation_t *rel);

/** Latest op for row_id in the delta log (0 if none). */
write_op_t col_delta_latest_op(const relation_t *rel, uint64_t row_id);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_COL_DELTA_H */

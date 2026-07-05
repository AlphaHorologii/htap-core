/**
 * @file col_store.h
 * @brief SoA column buffers synced with row_store (seed, commit ts, merge).
 */
#ifndef HTAP_COL_STORE_H
#define HTAP_COL_STORE_H

#include <stddef.h>
#include <stdint.h>

#include "col_delta.h"
#include "txn.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct col_store_t col_store_t;

typedef struct col_merge_stats_t {
    uint64_t rows_patched;
    uint64_t rows_deleted;
    uint64_t rows_remaining;
} col_merge_stats_t;

typedef struct col_write_entry_t {
    uint64_t row_id;
    write_op_t op;
} col_write_entry_t;

typedef enum col_err_t {
    COL_OK = 0,
    COL_ERR = -1,
    COL_ERR_MERGE_BUSY = -2,
    COL_BUSY_ROW_FALLBACK = -3,
    COL_ERR_VISIBLE_CONFLICT = -4
} col_err_t;

typedef enum col_plan_mode_t {
    COL_PLAN_COLUMN_ONLY = 0,
    COL_PLAN_OVERLAY = 1,
    COL_PLAN_MERGE_BUSY = 2
} col_plan_mode_t;

col_store_t *col_store_create(void);
void col_store_destroy(col_store_t *col);
void col_store_attach(relation_t *rel, col_store_t *col);

/**
 * Fill column arrays for row_id in [0, next_row_id) at read_ts.
 * Sets seed_row_id_bound and col_base_ts = read_ts.
 */
int col_store_seed(relation_t *rel, uint64_t read_ts);

/** Merge-time write of one row into column buffers. */
int col_store_patch_row(col_store_t *col, uint64_t row_id, const row_t *row);

/**
 * Commit hook (no-op): prefix dirty state is tracked in col_delta in_delta[].
 */
int col_store_on_commit(relation_t *rel,
                        const col_write_entry_t *entries, size_t n,
                        uint64_t commit_ts);

/** True while col_store_merge holds merge_in_progress. */
int col_merge_busy(const relation_t *rel);

/** True when prefix column buffers at row_id may be read (!in_delta, live key). */
int col_row_stable(const relation_t *rel, uint64_t row_id);

/** OVERLAY when column store + delta are attached (always scan delta). */
col_plan_mode_t col_plan_mode(const relation_t *rel);

/**
 * GROUP BY at latest SI snapshot.
 * One-shot: txn_begin → internal col aggregate at txn_read_ts → txn_abort.
 * If column store is busy merging, falls back to row txn_aggregate.
 */
int col_aggregate_visible(const relation_t *rel, group_result_t *results);

/**
 * GROUP BY at an active txn snapshot.
 * If column store is busy merging, falls back to row txn_aggregate.
 */
int col_aggregate_txn(const relation_t *rel, txn_t *txn,
                      group_result_t *results);

/**
 * Attempt automatic column merge from higher layer (e.g. commit path).
 * Does not run from column read APIs. Merges one delta segment per call:
 * fold through the next commit_ts above col_base_ts, capped at min_read_ts
 * when active readers exist, or latest when quiescent.
 */
int maybe_auto_col_merge(relation_t *rel);

const col_store_t *col_store_get(const relation_t *rel);
uint64_t col_store_seed_bound(const relation_t *rel);
uint64_t col_store_base_ts(const relation_t *rel);

/** Physical column buffer at row_id (ignores stability / delta). */
int col_store_read_buffer(const relation_t *rel, uint64_t row_id, row_t *out);

/**
 * Pointers to seeded prefix arrays for read-only scans (no delta overlay).
 * Valid after col_store_seed; num_rows == seed_row_id_bound.
 */
int col_store_agg_arrays(const relation_t *rel, const int32_t **keys_out,
                         const int64_t **amounts_out, uint64_t *num_rows_out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_COL_STORE_H */

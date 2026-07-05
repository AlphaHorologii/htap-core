/**
 * @file txn_test_helpers.h
 * @brief Shared helpers for txn correctness suites.
 *
 * Layer intent (黑盒 / 灰盒 / 白盒):
 *   黑盒 — txn_*、aggregate_visible checksum、relation_row_live；
 *         用例不直接读 col_delta / col_store_read_buffer 等。
 *   灰盒 — txn_aggregate vs col_aggregate_visible/col_aggregate_txn、check_col_workflow；
 *         行存 oracle 须经 txn（SI）；无 txn 的任意 read_ts 扫描不在契约内。
 *   白盒 — col_delta_*、col_store_read_buffer、col_row_stable、
 *         col_plan_mode、HTAP_MERGE_PAUSE 等实现机制。
 */
#ifndef HTAP_TXN_TEST_HELPERS_H
#define HTAP_TXN_TEST_HELPERS_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>

#include "generator.h"
#include "txn.h"
#include "col_store.h"

#ifdef __cplusplus
extern "C" {
#endif

extern int txn_test_tests_run;
extern int txn_test_tests_failed;

/** Pre-seeded column baseline: 100k rows snapshotted at col_base_ts=0 (no clock bootstrap). */
#define TXN_TEST_COL_BASE_TUPLES 100000ull
#define TXN_TEST_COL_BASE_GROUPS 100ull
/** Matches COL_AUTO_MERGE_TS_GAP_THRESHOLD in col_store.c. */
#define TXN_TEST_TS_MERGE_GAP 1000u
/** Bootstrap / drive advance: gap + headroom so merge fires with margin. */
#define TXN_TEST_TS_BOOTSTRAP 1100u

void txn_test_fail(const char *name, const char *msg);
void txn_test_pass(const char *name);

int txn_test_results_equal(const group_result_t *a, const group_result_t *b,
                           uint64_t num_groups);

/** Quiescent latest: txn_begin → txn_aggregate → txn_abort. */
int txn_test_row_aggregate_latest(const relation_t *rel,
                                  group_result_t *results);

int txn_test_col_aggregate_maybe_row(const relation_t *rel, uint64_t read_ts,
                                     group_result_t *results);

int txn_test_col_row_matches_buffer(const relation_t *rel, uint64_t row_id);

uint64_t txn_test_count_col_stable(const relation_t *rel);

int txn_test_check_col_overlay(relation_t *rel, const char *name);
int txn_test_check_col_after_merge(relation_t *rel, const char *name);
int txn_test_check_col_workflow(relation_t *rel, const char *name);
int txn_test_check_aggregate_paths_ex(relation_t *rel, const char *name,
                                      int include_col);

int txn_test_visible_checksum(const relation_t *rel, uint64_t *out);
int txn_test_read_visible_amount(relation_t *rel, uint64_t row_id,
                                 int64_t *amount);

int txn_test_setup_base(relation_t *rel, dataset_params_t *params,
                        uint64_t tuples, uint64_t groups);

/** @param map_max 0 => tuples + HTAP_ROW_MAP_MIN_SLOTS insert headroom. */
int txn_test_setup_base_map(relation_t *rel, dataset_params_t *params,
                            uint64_t tuples, uint64_t groups,
                            uint64_t map_max);

/**
 * 100k row dataset + txn attach + col_store_seed at latest (ts 0).
 * Does not advance commit clock; drive supplies real TP workload before merge.
 */
int txn_test_setup_col_base(relation_t *rel, dataset_params_t *params);

/** Commit one single-statement update txn (read + amount++ + commit). */
int txn_test_commit_single_update(relation_t *rel, uint64_t row_id);

/**
 * Advance row/col commit clock to @a target_latest_ts without col_delta.
 * Live row heads are stamped at target_latest_ts.
 */
int txn_test_bootstrap_timestamps(relation_t *rel, uint64_t target_latest_ts);

/**
 * Run @a n single-statement TP txns cycling insert / update / delete.
 * Targets high row-id band to avoid colliding with test fixtures on low ids.
 */
int txn_test_run_tp_txns(relation_t *rel, const dataset_params_t *dp,
                         unsigned n);

void txn_test_fill_workload(txn_workload_params_t *wp,
                            const dataset_params_t *dp, uint64_t txn_count,
                            unsigned seed);

int txn_test_run_workload(relation_t *rel, const dataset_params_t *dp,
                          uint64_t txn_count, uint32_t nthreads,
                          unsigned seed, txn_workload_stats_t *stats,
                          uint64_t *checksum_out);

/**
 * Row txn_aggregate (SI) vs col_aggregate_txn at same read_ts.
 * @return 0 match, 1 busy fallback, -1 error or mismatch.
 */
int txn_test_col_matches_oracle_txn(const relation_t *rel, txn_t *txn);

/** Quiescent latest COV: txn_begin → compare row txn_aggregate vs col. */
int txn_test_col_matches_oracle_latest(const relation_t *rel);

/**
 * Drive automatic column merge: TXN_TEST_TS_BOOTSTRAP single-statement I/U/D
 * txns, holder txn, aggregate_visible.
 */
int txn_test_drive_auto_merge(relation_t *rel);

/** Commit a single-row amount update (gray-box workload helper). */
int txn_test_commit_update_amount(relation_t *rel, uint64_t row_id,
                                  int64_t new_amount);

uint32_t txn_test_xorshift32(uint32_t *state);

typedef struct {
    relation_t *rel;
    dataset_params_t params;
    uint64_t txn_per_thread;
    uint32_t ops_min;
    uint32_t ops_max;
    _Atomic uint64_t committed;
    _Atomic uint64_t aborted;
    _Atomic uint64_t ops_done;
} txn_test_mt_multi_op_ctx_t;

typedef struct {
    txn_test_mt_multi_op_ctx_t *shared;
    uint32_t thread_id;
    uint32_t seed;
} txn_test_mt_multi_op_thread_arg_t;

void *txn_test_stress_mt_multi_op_thread(void *arg);

typedef struct {
    relation_t *rel;
    col_merge_stats_t stats;
    int rc;
} txn_test_merge_busy_ctx_t;

void *txn_test_merge_busy_thread(void *arg);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_TXN_TEST_HELPERS_H */

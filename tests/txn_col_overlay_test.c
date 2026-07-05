/**
 * @file txn_col_overlay_test.c
 * @brief Column-store single-thread: overlay oracle (gray-box) + internals (white-box).
 *
 * Test layers:
 *   灰盒 — col_aggregate ≡ txn_aggregate（quiescent latest）。
 *   白盒 — 列存机制：seed、delta、merge、stable、col_plan_mode、
 *         HTAP_MERGE_PAUSE 等内部状态与缓冲断言。
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "col_delta.h"
#include "col_store.h"
#include "col_store_internal.h"
#include "generator.h"
#include "htap_core.h"
#include "row_gen.h"
#include "txn.h"
#include "txn_internal.h"
#include "txn_test_helpers.h"

typedef struct {
    uint64_t rows[8];
    unsigned len;
} col_delta_collect_ctx_t;

static int
col_delta_collect_cb(const relation_t *rel, uint64_t row_id, write_op_t op,
                     void *ctx)
{
    col_delta_collect_ctx_t *c = (col_delta_collect_ctx_t *)ctx;

    (void)rel;
    (void)op;
    if (c->len >= 8)
        return -1;
    c->rows[c->len++] = row_id;
    return 0;
}

static void
test_col_store_seed(void)
{
    const char *name = "col_store_seed";
    relation_t rel;
    dataset_params_t params;
    uint64_t rid;
    row_t row;
    row_t buf;
    uint64_t read_ts;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    if (col_store_seed_bound(&rel) != relation_next_row_id_load(&rel)) {
        txn_test_fail(name, "seed_row_id_bound");
        delete_relation(&rel);
        return;
    }

    read_ts = col_store_base_ts(&rel);
    {
        static const uint64_t sample_ids[] = {
            0, 1, 2, 7, 42, 999, 4096, 9999, 50000, 99999,
        };
        size_t si;

        for (si = 0; si < sizeof(sample_ids) / sizeof(sample_ids[0]); si++) {
            rid = sample_ids[si];
            if (rid >= relation_next_row_id_load(&rel))
                continue;
            if (relation_read_at_ts(&rel, rid, read_ts, &row) != 0)
                continue;
            if (col_store_read_buffer(&rel, rid, &buf) != 0) {
                txn_test_fail(name, "read buffer");
                delete_relation(&rel);
                return;
            }
            if (buf.group_key != row.group_key || buf.amount != row.amount ||
                buf.quantity != row.quantity || buf.score != row.score) {
                txn_test_fail(name, "seed column mismatch");
                delete_relation(&rel);
                return;
            }
        }
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_aggregate_seed(void)
{
    const char *name = "col_aggregate_seed";
    relation_t rel;
    dataset_params_t params;
    group_result_t *ref;
    group_result_t *col;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    col = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*col));
    if (!ref || !col) {
        free(ref);
        free(col);
        txn_test_fail(name, "calloc");
        delete_relation(&rel);
        return;
    }

    if (txn_test_row_aggregate_latest(&rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(&rel, 0, col) != 0) {
        txn_test_fail(name, "aggregate");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (!txn_test_results_equal(ref, col, rel.num_groups)) {
        txn_test_fail(name, "seed aggregate mismatch");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (col_plan_mode(&rel) != COL_PLAN_OVERLAY) {
        txn_test_fail(name, "expected OVERLAY");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (col_store_base_ts(&rel) != 0) {
        txn_test_fail(name, "col_base_ts");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }

    free(ref);
    free(col);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_stale_on_commit(void)
{
    const char *name = "col_stale_on_commit";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    row_t buf;
    row_t head;
    int64_t base_amt;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 4, &base_amt) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 4, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base_amt + 999;
    if (txn_update(txn, 4, &row) != TXN_OK ||
        txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update commit");
        return;
    }
    txn_free(txn);

    if (!col_delta_contains(&rel, 4)) {
        delete_relation(&rel);
        txn_test_fail(name, "delta contains");
        return;
    }
    if (col_row_stable(&rel, 4)) {
        delete_relation(&rel);
        txn_test_fail(name, "not stable after update");
        return;
    }
    if (col_store_read_buffer(&rel, 4, &buf) != 0 ||
        buf.amount != base_amt) {
        delete_relation(&rel);
        txn_test_fail(name, "stale column buffer");
        return;
    }
    if (relation_read_at_ts(&rel, 4, relation_latest_committed_ts(&rel),
                            &head) != 0 ||
        head.amount != base_amt + 999) {
        delete_relation(&rel);
        txn_test_fail(name, "row head after commit");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_row_stable(void)
{
    const char *name = "col_row_stable";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    if (!col_row_stable(&rel, 0)) {
        delete_relation(&rel);
        txn_test_fail(name, "seed row should be stable");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin update");
        return;
    }
    if (txn_read(txn, 2, &row) != TXN_OK ||
        txn_update(txn, 2, &row) != TXN_OK ||
        txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update row 2");
        return;
    }
    txn_free(txn);
    if (col_row_stable(&rel, 2)) {
        delete_relation(&rel);
        txn_test_fail(name, "updated row unstable");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin delete");
        return;
    }
    if (txn_delete(txn, 3) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "delete row 3");
        return;
    }
    txn_free(txn);
    if (col_row_stable(&rel, 3) || relation_row_live(&rel, 3)) {
        delete_relation(&rel);
        txn_test_fail(name, "deleted row not live");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_merge_patch(void)
{
    const char *name = "col_merge_patch";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    int64_t base_amt;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 7, &base_amt) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 7, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base_amt + 500;
    if (txn_update(txn, 7, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "pump auto merge");
        return;
    }
    if (!col_row_stable(&rel, 7) ||
        !txn_test_col_row_matches_buffer(&rel, 7)) {
        delete_relation(&rel);
        txn_test_fail(name, "buffer matches row");
        return;
    }
    if (col_delta_contains(&rel, 7)) {
        delete_relation(&rel);
        txn_test_fail(name, "delta cleared for prefix");
        return;
    }
    if (!txn_test_check_col_overlay(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_merge_post_overlay(void)
{
    const char *name = "merge_post_overlay";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    int64_t base;
    uint64_t merge_ts;
    uint64_t seed_bound;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 11, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 11, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base + 321;
    if (txn_update(txn, 11, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    merge_ts = relation_latest_committed_ts(&rel);
    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "drive merge");
        return;
    }
    if (col_store_base_ts(&rel) != merge_ts + TXN_TEST_TS_BOOTSTRAP) {
        delete_relation(&rel);
        txn_test_fail(name, "col_base_ts at merge");
        return;
    }
    seed_bound = col_store_seed_bound(&rel);
    if (col_plan_mode(&rel) != COL_PLAN_OVERLAY) {
        delete_relation(&rel);
        txn_test_fail(name, "OVERLAY after merge");
        return;
    }
    if (col_store_seed_bound(&rel) <= TXN_TEST_COL_BASE_TUPLES) {
        delete_relation(&rel);
        txn_test_fail(name, "bound grew after tail columnize");
        return;
    }
    if (relation_next_row_id_load(&rel) < seed_bound) {
        delete_relation(&rel);
        txn_test_fail(name, "bound exceeds next_row_id");
        return;
    }
    if (!txn_test_check_col_overlay(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_merge_delete(void)
{
    const char *name = "col_merge_delete";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_delete(txn, 5) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "delete commit");
        return;
    }
    txn_free(txn);

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "auto merge");
        return;
    }
    if (col_row_stable(&rel, 5) || relation_row_live(&rel, 5)) {
        delete_relation(&rel);
        txn_test_fail(name, "deleted row not stable/live");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_merge_busy(void)
{
    const char *name = "col_merge_busy";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    txn_test_merge_busy_ctx_t mctx;
    pthread_t tid;
    group_result_t *ref;
    group_result_t *col;
    uint64_t read_ts;
    int rv;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 10, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount += 100;
    if (txn_update(txn, 10, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (setenv("HTAP_MERGE_PAUSE", "1", 1) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "setenv");
        return;
    }

    memset(&mctx, 0, sizeof(mctx));
    mctx.rel = &rel;
    if (pthread_create(&tid, NULL, txn_test_merge_busy_thread, &mctx) != 0) {
        unsetenv("HTAP_MERGE_PAUSE");
        delete_relation(&rel);
        txn_test_fail(name, "pthread_create");
        return;
    }
    usleep(200000);

    read_ts = relation_latest_committed_ts(&rel);
    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    col = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*col));
    if (!ref || !col) {
        pthread_join(tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "calloc");
        return;
    }

    rv = col_aggregate_visible(&rel, col);
    if (rv != COL_BUSY_ROW_FALLBACK && rv != COL_OK) {
        pthread_join(tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "expected busy fallback");
        return;
    }

    if (txn_test_row_aggregate_latest(&rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(&rel, read_ts, col) != 0 ||
        !txn_test_results_equal(ref, col, rel.num_groups)) {
        pthread_join(tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "row fallback during merge");
        return;
    }

    pthread_join(tid, NULL);
    unsetenv("HTAP_MERGE_PAUSE");

    if (mctx.rc != COL_OK) {
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "merge finish");
        return;
    }

    free(ref);
    free(col);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_merge_idempotent(void)
{
    const char *name = "merge_idempotent";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    int64_t base;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 2, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 2, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base + 999;
    if (txn_update(txn, 2, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "pump auto merge");
        return;
    }

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "pump auto merge idempotent");
        return;
    }
    if (col_plan_mode(&rel) != COL_PLAN_OVERLAY) {
        delete_relation(&rel);
        txn_test_fail(name, "OVERLAY");
        return;
    }
    if (!txn_test_check_col_overlay(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_merge_multi_row(void)
{
    const char *name = "merge_multi_row";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t rid;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    for (rid = 0; rid < 10; rid++) {
        if (txn_read(txn, rid, &row) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "read");
            return;
        }
        row.amount += (int64_t)(rid + 1) * 10;
        if (txn_update(txn, rid, &row) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "update");
            return;
        }
    }
    if (txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "pump auto merge");
        return;
    }

    for (rid = 0; rid < 10; rid++) {
        if (!col_row_stable(&rel, rid) ||
            !txn_test_col_row_matches_buffer(&rel, rid)) {
            delete_relation(&rel);
            txn_test_fail(name, "merged row stable");
            return;
        }
    }

    if (txn_test_commit_single_update(&rel, 42) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "post-merge commit");
        return;
    }
    if (col_plan_mode(&rel) != COL_PLAN_OVERLAY || !col_delta_contains(&rel, 42)) {
        delete_relation(&rel);
        txn_test_fail(name, "post-merge overlay delta");
        return;
    }

    for (rid = 0; rid < 10; rid++) {
        if (!txn_test_col_row_matches_buffer(&rel, rid)) {
            delete_relation(&rel);
            txn_test_fail(name, "buffer match");
            return;
        }
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_tail_insert(void)
{
    const char *name = "col_tail_insert";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t tail_id;
    uint64_t bound;
    group_result_t *ref;
    group_result_t *col;
    uint64_t read_ts;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    bound = col_store_seed_bound(&rel);

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read template");
        return;
    }
    tail_id = relation_next_row_id_load(&rel);
    row.amount = 888888;
    if (txn_insert(txn, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "insert tail");
        return;
    }
    txn_free(txn);

    if (tail_id < bound) {
        delete_relation(&rel);
        txn_test_fail(name, "expected tail row_id >= bound");
        return;
    }
    if (!col_delta_contains(&rel, tail_id)) {
        delete_relation(&rel);
        txn_test_fail(name, "tail in delta");
        return;
    }

    read_ts = relation_latest_committed_ts(&rel);
    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    col = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*col));
    if (!ref || !col) {
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "calloc");
        return;
    }
    if (txn_test_row_aggregate_latest(&rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(&rel, read_ts, col) != 0 ||
        !txn_test_results_equal(ref, col, rel.num_groups)) {
        txn_test_fail(name, "overlay with tail insert");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }

    if (txn_test_drive_auto_merge(&rel) != 0) {
        txn_test_fail(name, "merge");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (col_store_seed_bound(&rel) <= bound) {
        txn_test_fail(name, "bound grew after tail columnize");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (col_delta_contains(&rel, tail_id)) {
        txn_test_fail(name, "tail delta cleared after columnize");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (!col_row_stable(&rel, tail_id) ||
        !txn_test_col_row_matches_buffer(&rel, tail_id)) {
        txn_test_fail(name, "tail stable after columnize");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }
    if (txn_test_row_aggregate_latest(&rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(&rel, read_ts, col) != 0 ||
        !txn_test_results_equal(ref, col, rel.num_groups)) {
        txn_test_fail(name, "aggregate after tail columnize");
        free(ref);
        free(col);
        delete_relation(&rel);
        return;
    }

    free(ref);
    free(col);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_delta(void)
{
    const char *name = "col_delta";
    relation_t rel;
    col_delta_t *delta;
    col_delta_entry_t entries[] = {
        { .row_id = 4, .op = WRITE_OP_UPDATE, .commit_ts = 0 },
        { .row_id = 100, .op = WRITE_OP_INSERT, .commit_ts = 0 },
        { .row_id = 3, .op = WRITE_OP_DELETE, .commit_ts = 0 },
        { .row_id = 60, .op = WRITE_OP_INSERT, .commit_ts = 0 },
        { .row_id = 55, .op = WRITE_OP_UPDATE, .commit_ts = 0 },
        { .row_id = 10, .op = WRITE_OP_INSERT, .commit_ts = 0 },
    };
    col_delta_collect_ctx_t ctx;

    txn_test_tests_run++;
    memset(&rel, 0, sizeof(rel));
    delta = col_delta_create();
    if (!delta) {
        txn_test_fail(name, "col_delta_create");
        return;
    }
    col_delta_attach(&rel, delta);
    if (col_delta_reserve(delta, 256) != 0) {
        col_delta_destroy(delta);
        txn_test_fail(name, "col_delta_reserve");
        return;
    }

    if (col_delta_on_commit(&rel, entries, 6, 100, 50) != 0) {
        col_delta_destroy(delta);
        txn_test_fail(name, "col_delta_on_commit");
        return;
    }

    if (col_delta_count(&rel) != 5) {
        col_delta_destroy(delta);
        txn_test_fail(name, "entry count after on_commit");
        return;
    }

    if (!col_delta_contains(&rel, 4) || !col_delta_contains(&rel, 3) ||
        !col_delta_contains(&rel, 60) || !col_delta_contains(&rel, 100) ||
        !col_delta_contains(&rel, 55)) {
        col_delta_destroy(delta);
        txn_test_fail(name, "in_delta set for logged rows");
        return;
    }
    if (col_delta_contains(&rel, 10)) {
        col_delta_destroy(delta);
        txn_test_fail(name, "in_delta clear for filtered rows");
        return;
    }

    memset(&ctx, 0, sizeof(ctx));
    if (col_delta_foreach(&rel, col_delta_collect_cb, &ctx) != 0 ||
        ctx.len != 5 || ctx.rows[0] != 4 || ctx.rows[1] != 100 ||
        ctx.rows[2] != 3 || ctx.rows[3] != 60 || ctx.rows[4] != 55) {
        col_delta_destroy(delta);
        txn_test_fail(name, "foreach order");
        return;
    }

    if (col_delta_drop_prefix(&rel, 50) != 0) {
        col_delta_destroy(delta);
        txn_test_fail(name, "drop_prefix");
        return;
    }

    if (col_delta_count(&rel) != 3) {
        col_delta_destroy(delta);
        txn_test_fail(name, "entry count after drop_prefix");
        return;
    }
    if (col_delta_contains(&rel, 4) || col_delta_contains(&rel, 3)) {
        col_delta_destroy(delta);
        txn_test_fail(name, "in_delta cleared for prefix rows");
        return;
    }
    if (!col_delta_contains(&rel, 60) || !col_delta_contains(&rel, 100) ||
        !col_delta_contains(&rel, 55)) {
        col_delta_destroy(delta);
        txn_test_fail(name, "in_delta kept for tail rows");
        return;
    }

    col_delta_destroy(delta);
    txn_test_pass(name);
}

static void
test_tail_insert_always_delta(void)
{
    const char *name = "tail_insert_always_delta";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t bound;
    uint64_t tail_ids[5];
    uint64_t i;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    bound = col_store_seed_bound(&rel);

    for (i = 0; i < 5; i++) {
        txn = txn_begin(&rel);
        if (!txn) {
            delete_relation(&rel);
            txn_test_fail(name, "begin");
            return;
        }
        if (txn_read(txn, 0, &row) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "read template");
            return;
        }
        row.amount = (int64_t)(100000 + i);
        if (txn_insert_gen(txn, &params, i, &tail_ids[i]) != TXN_OK ||
            txn_commit(txn) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "insert");
            return;
        }
        txn_free(txn);

        if (tail_ids[i] < bound || !col_delta_contains(&rel, tail_ids[i])) {
            fprintf(stderr, "  tail_id=%llu bound=%llu\n",
                    (unsigned long long)tail_ids[i],
                    (unsigned long long)bound);
            delete_relation(&rel);
            txn_test_fail(name, "tail delta");
            return;
        }
        if (txn_test_col_matches_oracle_latest(&rel) != 0) {
            delete_relation(&rel);
            txn_test_fail(name, "oracle");
            return;
        }
    }

    for (;;) {
        uint64_t before = col_store_base_ts(&rel);

        if (col_store_merge(&rel, NULL) != COL_OK) {
            delete_relation(&rel);
            txn_test_fail(name, "merge pump");
            return;
        }
        if (col_store_base_ts(&rel) == before)
            break;
    }
    for (i = 0; i < 5; i++) {
        if (col_delta_contains(&rel, tail_ids[i])) {
            delete_relation(&rel);
            txn_test_fail(name, "tail delta cleared after columnize");
            return;
        }
        if (!col_row_stable(&rel, tail_ids[i]) ||
            !txn_test_col_row_matches_buffer(&rel, tail_ids[i])) {
            delete_relation(&rel);
            txn_test_fail(name, "tail stable after columnize");
            return;
        }
    }
    if (col_store_seed_bound(&rel) <= bound) {
        delete_relation(&rel);
        txn_test_fail(name, "bound grew after tail columnize");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_col_tail_columnize(void)
{
    const char *name = "col_tail_columnize";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    row_t buf;
    uint64_t bound;
    uint64_t tail_id;
    col_merge_stats_t stats;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    bound = col_store_seed_bound(&rel);

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read template");
        return;
    }
    row.amount = 424242;
    if (txn_insert(txn, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "insert tail");
        return;
    }
    txn_free(txn);

    tail_id = bound;
    if (tail_id >= relation_next_row_id_load(&rel)) {
        delete_relation(&rel);
        txn_test_fail(name, "tail row_id");
        return;
    }
    if (!col_delta_contains(&rel, tail_id)) {
        delete_relation(&rel);
        txn_test_fail(name, "tail in delta before merge");
        return;
    }

    memset(&stats, 0, sizeof(stats));
    if (col_store_merge(&rel, &stats) != COL_OK) {
        delete_relation(&rel);
        txn_test_fail(name, "merge");
        return;
    }
    if (col_store_seed_bound(&rel) <= bound) {
        delete_relation(&rel);
        txn_test_fail(name, "bound grew");
        return;
    }
    if (col_delta_contains(&rel, tail_id)) {
        delete_relation(&rel);
        txn_test_fail(name, "tail delta cleared");
        return;
    }
    if (!col_row_stable(&rel, tail_id)) {
        delete_relation(&rel);
        txn_test_fail(name, "tail stable");
        return;
    }
    if (col_store_read_buffer(&rel, tail_id, &buf) != COL_OK ||
        buf.amount != 424242) {
        delete_relation(&rel);
        txn_test_fail(name, "tail read_buffer");
        return;
    }
    if (txn_test_col_matches_oracle_latest(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "oracle after columnize");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_prefix_insert_filtered(void)
{
    const char *name = "prefix_insert_filtered";
    relation_t rel;
    col_delta_t *delta;
    col_delta_entry_t entries[] = {
        { .row_id = 3, .op = WRITE_OP_INSERT, .commit_ts = 0 },
        { .row_id = 100, .op = WRITE_OP_INSERT, .commit_ts = 0 },
    };

    txn_test_tests_run++;
    memset(&rel, 0, sizeof(rel));
    delta = col_delta_create();
    if (!delta) {
        txn_test_fail(name, "delta create");
        return;
    }
    col_delta_attach(&rel, delta);
    if (col_delta_reserve(delta, 256) != 0) {
        col_delta_destroy(delta);
        txn_test_fail(name, "col_delta_reserve");
        return;
    }

    if (col_delta_on_commit(&rel, entries, 2, 50, 50) != 0) {
        col_delta_destroy(delta);
        txn_test_fail(name, "on_commit");
        return;
    }
    if (col_delta_contains(&rel, 3)) {
        col_delta_destroy(delta);
        txn_test_fail(name, "prefix insert in delta");
        return;
    }
    if (!col_delta_contains(&rel, 100) || col_delta_count(&rel) != 1) {
        col_delta_destroy(delta);
        txn_test_fail(name, "tail insert missing");
        return;
    }

    col_delta_destroy(delta);
    txn_test_pass(name);
}

static void
test_stable_invariant(void)
{
    const char *name = "stable_invariant";
    relation_t rel;
    dataset_params_t params;
    uint32_t rng = 0xDEADBEEFu;
    uint32_t step;
    uint32_t i;
    uint64_t bound;
    uint64_t rid;
    uint64_t read_ts;
    row_t buf;
    row_t row;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    bound = col_store_seed_bound(&rel);

    for (step = 0; step < 40; step++) {
        uint32_t pick = txn_test_xorshift32(&rng) % 100u;
        txn_t *txn;

        if (pick < 50u) {
            uint64_t target =
                (uint64_t)(txn_test_xorshift32(&rng) % (uint32_t)bound);

            if (relation_row_live(&rel, target) &&
                txn_test_commit_update_amount(
                    &rel, target,
                    (int64_t)(txn_test_xorshift32(&rng) % 10000)) != 0) {
                delete_relation(&rel);
                txn_test_fail(name, "update");
                return;
            }
        } else if (pick < 70u) {
            txn = txn_begin(&rel);
            if (!txn) {
                delete_relation(&rel);
                txn_test_fail(name, "delete begin");
                return;
            }
            rid = (uint64_t)(txn_test_xorshift32(&rng) % (uint32_t)bound);
            if (txn_delete(txn, rid) == TXN_OK)
                (void)txn_commit(txn);
            else
                txn_abort(txn);
            txn_free(txn);
        } else {
            col_merge_stats_t stats;

            memset(&stats, 0, sizeof(stats));
            (void)maybe_auto_col_merge(&rel);
        }

        read_ts = relation_latest_committed_ts(&rel);
        if (txn_test_col_matches_oracle_latest(&rel) != 0) {
            delete_relation(&rel);
            txn_test_fail(name, "oracle");
            return;
        }

        for (i = 0; i < 64; i++) {
            rid = (uint64_t)(txn_test_xorshift32(&rng) % (uint32_t)bound);
            if (!col_row_stable(&rel, rid))
                continue;
            if (col_store_read_buffer(&rel, rid, &buf) != 0 ||
                relation_read_at_ts(&rel, rid, read_ts, &row) != 0) {
                delete_relation(&rel);
                txn_test_fail(name, "stable read");
                return;
            }
            if (buf.group_key != row.group_key || buf.amount != row.amount ||
                buf.quantity != row.quantity || buf.score != row.score) {
                delete_relation(&rel);
                txn_test_fail(name, "stable buffer mismatch");
                return;
            }
        }
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

int
main(void)
{
    printf("=== txn_col_overlay_test ===\n\n");

    /* 灰盒：quiescent latest 下行存 txn_aggregate ≡ col_aggregate */
    printf("-- oracle (gray-box) --\n");
    test_col_aggregate_seed();

    /* 白盒：delta / 列缓冲 / merge 统计 / merge_busy 钩子等内部不变量 */
    printf("\n-- column internals (white-box) --\n");
    test_col_store_seed();
    test_col_stale_on_commit();
    test_col_row_stable();
    test_col_merge_patch();
    test_merge_post_overlay();
    test_col_merge_delete();
    test_col_merge_busy();
    test_merge_idempotent();
    test_merge_multi_row();
    test_col_tail_insert();
    test_col_tail_columnize();
    test_col_delta();
    test_tail_insert_always_delta();
    test_prefix_insert_filtered();
    test_stable_invariant();

    printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
           txn_test_tests_failed);
    return txn_test_tests_failed ? 1 : 0;
}

/**
 * @file txn_snapshot_col_test.c
 * @brief MVCC × column-store cross scenarios (black-box / gray-box / white-box).
 *
 * Test layers:
 *   黑盒 — 长快照期间 txn_read 不漂移（纯事务 API）。
 *   灰盒 — 冻结 read_ts 下 col_aggregate ≡ txn_aggregate(holder)；
 *         merge 后 quiescent latest（见 engine_limit）。
 *   白盒 — commit 后 buffer stale、col_plan_mode、物化与 GC pin 等内部状态。
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "col_store.h"
#include "txn.h"
#include "txn_internal.h"
#include "txn_test_helpers.h"

static void
test_long_snapshot_txn_read_frozen(void)
{
    const char *name = "long_snapshot_txn_read_frozen";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    row_t row;
    int64_t snap[8];
    uint32_t i;
    uint32_t step;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }
    for (i = 0; i < 8; i++) {
        if (txn_read(holder, i, &row) != TXN_OK) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "holder read");
            return;
        }
        snap[i] = row.amount;
    }

    for (step = 0; step < 6; step++) {
        txn_t *w;

        w = txn_begin(&rel);
        if (!w) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer begin");
            return;
        }
        if (txn_read(w, step, &row) != TXN_OK) {
            txn_free(w);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer read");
            return;
        }
        row.amount += (int64_t)(step + 1) * 500;
        if (txn_update(w, step, &row) != TXN_OK || txn_commit(w) != TXN_OK) {
            txn_free(w);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer commit");
            return;
        }
        txn_free(w);

        for (i = 0; i < 8; i++) {
            if (txn_read(holder, i, &row) != TXN_OK ||
                row.amount != snap[i]) {
                txn_free(holder);
                delete_relation(&rel);
                txn_test_fail(name, "holder drift");
                return;
            }
        }
    }

    txn_free(holder);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_long_snapshot_col_oracle_frozen(void)
{
    const char *name = "long_snapshot_col_oracle_frozen";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    row_t row;
    group_result_t *frozen_col;
    group_result_t *frozen_ref;
    uint32_t step;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }

    frozen_col = (group_result_t *)calloc((size_t)rel.num_groups,
                                          sizeof(group_result_t));
    frozen_ref = (group_result_t *)calloc((size_t)rel.num_groups,
                                          sizeof(group_result_t));
    if (!frozen_col || !frozen_ref) {
        free(frozen_col);
        free(frozen_ref);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "calloc");
        return;
    }
    if (txn_aggregate(holder, frozen_ref) != 0 ||
        col_aggregate_txn(&rel, holder, frozen_col) == COL_ERR) {
        free(frozen_col);
        free(frozen_ref);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "freeze aggregate");
        return;
    }

    for (step = 0; step < 6; step++) {
        txn_t *w;
        group_result_t *cur_col;
        group_result_t *cur_ref;

        w = txn_begin(&rel);
        if (!w) {
            free(frozen_col);
            free(frozen_ref);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer begin");
            return;
        }
        if (txn_read(w, step, &row) != TXN_OK) {
            txn_free(w);
            free(frozen_col);
            free(frozen_ref);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer read");
            return;
        }
        row.amount += (int64_t)(step + 1) * 500;
        if (txn_update(w, step, &row) != TXN_OK || txn_commit(w) != TXN_OK) {
            txn_free(w);
            free(frozen_col);
            free(frozen_ref);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer commit");
            return;
        }
        txn_free(w);

        cur_col = (group_result_t *)calloc((size_t)rel.num_groups,
                                           sizeof(group_result_t));
        cur_ref = (group_result_t *)calloc((size_t)rel.num_groups,
                                           sizeof(group_result_t));
        if (!cur_col || !cur_ref) {
            free(cur_col);
            free(cur_ref);
            free(frozen_col);
            free(frozen_ref);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "calloc step");
            return;
        }
        if (txn_aggregate(holder, cur_ref) != 0 ||
            col_aggregate_txn(&rel, holder, cur_col) == COL_ERR ||
            !txn_test_results_equal(frozen_ref, cur_ref, rel.num_groups) ||
            !txn_test_results_equal(frozen_col, cur_col, rel.num_groups)) {
            free(cur_col);
            free(cur_ref);
            free(frozen_col);
            free(frozen_ref);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "frozen col aggregate");
            return;
        }
        free(cur_col);
        free(cur_ref);
    }

    txn_free(holder);
    free(frozen_col);
    free(frozen_ref);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_historical_ts_after_merge(void)
{
    const char *name = "historical_ts_after_merge";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    txn_t *pin;
    row_t row;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    pin = txn_begin(&rel);
    if (!pin) {
        delete_relation(&rel);
        txn_test_fail(name, "pin begin");
        return;
    }

    if (txn_test_read_visible_amount(&rel, 9, &row.amount) != 0) {
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 9, &row) != TXN_OK) {
        txn_free(txn);
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "read1");
        return;
    }
    row.amount += 100;
    if (txn_update(txn, 9, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "commit1");
        return;
    }
    txn_free(txn);

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 9, &row) != TXN_OK) {
        txn_free(txn);
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "read2");
        return;
    }
    row.amount += 100;
    if (txn_update(txn, 9, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "commit2");
        return;
    }
    txn_free(txn);

    if (txn_test_col_matches_oracle_latest(&rel) != 0) {
        txn_free(pin);
        delete_relation(&rel);
        txn_test_fail(name, "pre-merge latest");
        return;
    }

    txn_free(pin);

    if (txn_test_drive_auto_merge(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "auto merge");
        return;
    }

    /*
     * engine_limit: col stable prefix is materialized at col_base_ts.
     * After merge with no further commits, latest == col_base_ts.
     */
    if (txn_test_col_matches_oracle_latest(&rel) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "at col_base_ts");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_commit_before_merge_stale_buffer(void)
{
    const char *name = "commit_before_merge_stale_buffer";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    row_t buf;
    int64_t base;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 6, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 6, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base + 4242;
    if (txn_update(txn, 6, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (col_plan_mode(&rel) != COL_PLAN_OVERLAY) {
        delete_relation(&rel);
        txn_test_fail(name, "col_plan_mode OVERLAY");
        return;
    }
    if (!col_delta_contains(&rel, 6) || col_row_stable(&rel, 6)) {
        delete_relation(&rel);
        txn_test_fail(name, "col_delta/stable");
        return;
    }
    if (col_store_read_buffer(&rel, 6, &buf) != 0 || buf.amount != base) {
        delete_relation(&rel);
        txn_test_fail(name, "stale buffer");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_commit_before_merge_oracle(void)
{
    const char *name = "commit_before_merge_oracle";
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
    if (txn_test_read_visible_amount(&rel, 6, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 6, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base + 4242;
    if (txn_update(txn, 6, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (!txn_test_check_col_overlay(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_merge_materializes_snapshot(void)
{
    const char *name = "merge_materializes_snapshot";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    row_t head;
    uint64_t merge_ts;
    int64_t base;
    int64_t expect_amt;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 8, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn || txn_read(txn, 8, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }
    row.amount = base + 777;
    expect_amt = row.amount;
    if (txn_update(txn, 8, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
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
    merge_ts = relation_latest_committed_ts(&rel);
    if (col_store_base_ts(&rel) != merge_ts) {
        delete_relation(&rel);
        txn_test_fail(name, "col_base_ts");
        return;
    }
    if (!col_row_stable(&rel, 8) ||
        !txn_test_col_row_matches_buffer(&rel, 8)) {
        delete_relation(&rel);
        txn_test_fail(name, "stable buffer");
        return;
    }
    if (relation_read_at_ts(&rel, 8, merge_ts, &head) != 0 ||
        head.amount != expect_amt) {
        delete_relation(&rel);
        txn_test_fail(name, "row at merge_ts");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_merge_gc_pin(void)
{
    const char *name = "merge_gc_pin";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    txn_t *writer;
    row_t row;
    int64_t snap_amt;
    int64_t latest_amt;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }
    if (txn_read(holder, 4, &row) != TXN_OK) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder read");
        return;
    }
    snap_amt = row.amount;

    writer = txn_begin(&rel);
    if (!writer || txn_read(writer, 4, &row) != TXN_OK) {
        txn_free(writer);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "writer read");
        return;
    }
    row.amount = snap_amt + 3333;
    if (txn_update(writer, 4, &row) != TXN_OK || txn_commit(writer) != TXN_OK) {
        txn_free(writer);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "writer commit");
        return;
    }
    txn_free(writer);

    {
        group_result_t *probe =
            (group_result_t *)calloc((size_t)rel.num_groups,
                                     sizeof(group_result_t));

        if (!probe || aggregate_visible(&rel, probe) != 0) {
            free(probe);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "auto merge while pinned");
            return;
        }
        free(probe);
    }

    if (txn_read(holder, 4, &row) != TXN_OK || row.amount != snap_amt) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder still old");
        return;
    }
    txn_free(holder);

    if (txn_test_drive_auto_merge(&rel) != 0 ||
        !txn_test_col_row_matches_buffer(&rel, 4)) {
        delete_relation(&rel);
        txn_test_fail(name, "post-pin merge");
        return;
    }

    if (txn_test_read_visible_amount(&rel, 4, &latest_amt) != 0 ||
        latest_amt != snap_amt + 3333) {
        delete_relation(&rel);
        txn_test_fail(name, "latest visible");
        return;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

int
main(void)
{
    printf("=== txn_snapshot_col_test (MVCC x column-store) ===\n\n");

    /* 黑盒：holder txn_read 冻结，不检查 col 路径 */
    printf("-- txn_read frozen (black-box) --\n\n");
    test_long_snapshot_txn_read_frozen();

    /* 灰盒：冻结 read_ts 的 col / 行存双路径 oracle */
    printf("\n-- col oracle (gray-box) --\n\n");
    test_long_snapshot_col_oracle_frozen();
    test_historical_ts_after_merge();

    /* 白盒：stale buffer、物化、GC pin 等列存内部断言 */
    printf("\n-- stale / merge (white-box) --\n\n");
    test_commit_before_merge_stale_buffer();
    test_commit_before_merge_oracle();
    test_merge_materializes_snapshot();
    test_merge_gc_pin();

    printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
           txn_test_tests_failed);
    return txn_test_tests_failed ? 1 : 0;
}

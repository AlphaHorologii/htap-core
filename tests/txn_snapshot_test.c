/**
 * @file txn_snapshot_test.c
 * @brief MVCC single-thread: client contract (black-box) + time-travel oracle (gray-box).
 *
 * Test layers (see also txn_test_helpers.h):
 *   黑盒 — 客户端契约：txn_*、aggregate_visible checksum、relation_row_live；
 *         不引用 col_store / col_delta 等内部 API。
 *   灰盒 — txn_aggregate / relation_row_live、终态 check_col_workflow；
 *         双路径一致性由 helper 封装，用例本身不窥探列存实现细节。
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "generator.h"
#include "row_gen.h"
#include "txn.h"
#include "txn_test_helpers.h"

static void
test_empty_write_set_commit(void)
{
    const char *name = "empty_write_set_commit";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    uint64_t cs_before = 0;
    uint64_t cs_after = 0;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 50, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_visible_checksum(&rel, &cs_before) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "checksum before");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (txn_test_visible_checksum(&rel, &cs_after) != 0 ||
        cs_before != cs_after) {
        delete_relation(&rel);
        txn_test_fail(name, "checksum changed");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_snapshot_persistence(void)
{
    const char *name = "snapshot_persistence";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    txn_t *writer;
    row_t row;
    int64_t snap[5];
    int64_t got;
    uint32_t i;
    uint32_t step;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 30, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }
    for (i = 0; i < 5; i++) {
        if (txn_read(holder, i, &row) != TXN_OK) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "holder read");
            return;
        }
        snap[i] = row.amount;
    }

    for (step = 0; step < 5; step++) {
        writer = txn_begin(&rel);
        if (!writer) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer begin");
            return;
        }
        if (txn_read(writer, step, &row) != TXN_OK) {
            txn_free(writer);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer read");
            return;
        }
        row.amount += (int64_t)(step + 1) * 1000;
        if (txn_update(writer, step, &row) != TXN_OK ||
            txn_commit(writer) != TXN_OK) {
            txn_free(writer);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer commit");
            return;
        }
        txn_free(writer);

        for (i = 0; i < 5; i++) {
            if (txn_read(holder, i, &row) != TXN_OK ||
                row.amount != snap[i]) {
                txn_free(holder);
                delete_relation(&rel);
                txn_test_fail(name, "holder saw committed write");
                return;
            }
        }
    }

    txn_free(holder);

    for (i = 0; i < 5; i++) {
        if (txn_test_read_visible_amount(&rel, i, &got) != 0 ||
            got != snap[i] + (int64_t)(i + 1) * 1000) {
            delete_relation(&rel);
            txn_test_fail(name, "latest visible after holder");
            return;
        }
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_own_write_replace(void)
{
    const char *name = "own_write_replace";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    int64_t amounts[3] = { 111, 222, 333 };
    uint32_t i;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 5, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read");
        return;
    }

    for (i = 0; i < 3; i++) {
        row.amount = amounts[i];
        if (txn_update(txn, 5, &row) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "update");
            return;
        }
        if (txn_read(txn, 5, &row) != TXN_OK || row.amount != amounts[i]) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "own-write read");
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

    if (txn_test_read_visible_amount(&rel, 5, &row.amount) != 0 ||
        row.amount != 333) {
        delete_relation(&rel);
        txn_test_fail(name, "after commit");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_multi_op_commit(void)
{
    const char *name = "multi_op_commit";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t new_row_id;
    int64_t base0;
    int64_t base1;
    int64_t got0;
    int64_t got1;
    int64_t a_new;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 0, &base0) != 0 ||
        txn_test_read_visible_amount(&rel, 1, &base1) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline read");
        return;
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read row 0");
        return;
    }
    row.amount = base0 + 111;
    if (txn_update(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update row 0");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK || row.amount != base0 + 111) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "own-write row 0");
        return;
    }

    if (txn_read(txn, 1, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read template row");
        return;
    }
    row_fill_for_insert(&row, &params, 424242u);
    if (txn_insert_gen(txn, &params, 424242u, &new_row_id) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "insert");
        return;
    }
    {
        int64_t expect_ins = row.amount;

        if (txn_read(txn, new_row_id, &row) != TXN_OK ||
            row.amount != expect_ins) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "own-write insert");
            return;
        }
    }

    if (txn_read(txn, 1, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read row 1");
        return;
    }
    row.amount = base1 + 222;
    if (txn_update(txn, 1, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update row 1");
        return;
    }
    if (txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "commit");
        return;
    }
    txn_free(txn);

    if (txn_test_read_visible_amount(&rel, 0, &got0) != 0 || got0 != base0 + 111) {
        delete_relation(&rel);
        txn_test_fail(name, "row 0 after commit");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 1, &got1) != 0 || got1 != base1 + 222) {
        delete_relation(&rel);
        txn_test_fail(name, "row 1 after commit");
        return;
    }
    {
        row_t expect;

        row_fill_for_insert(&expect, &params, 424242u);
        if (txn_test_read_visible_amount(&rel, new_row_id, &a_new) != 0 ||
            a_new != expect.amount) {
            delete_relation(&rel);
            txn_test_fail(name, "inserted row after commit");
            return;
        }
    }
    if (rel.num_tuples != 21) {
        fprintf(stderr, "  expected 21 tuples, got %llu\n",
                (unsigned long long)rel.num_tuples);
        delete_relation(&rel);
        txn_test_fail(name, "tuple count");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_multi_op_abort(void)
{
    const char *name = "multi_op_abort";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t new_row_id;
    uint64_t cs_before = 0;
    uint64_t cs_after = 0;
    uint64_t tuples_before;
    int64_t base0;
    int64_t after0;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_visible_checksum(&rel, &cs_before) != 0 ||
        txn_test_read_visible_amount(&rel, 0, &base0) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }
    tuples_before = rel.num_tuples;

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "begin");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read row 0");
        return;
    }
    row.amount = base0 + 999;
    if (txn_update(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update row 0");
        return;
    }
    if (txn_read(txn, 1, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read insert template");
        return;
    }
    row.amount = 12345;
    if (txn_insert_gen(txn, &params, 424242u, &new_row_id) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "insert");
        return;
    }
    if (txn_read(txn, 2, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read row 2");
        return;
    }
    row.amount += 1;
    if (txn_update(txn, 2, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "update row 2");
        return;
    }
    txn_abort(txn);
    txn_free(txn);

    if (txn_test_visible_checksum(&rel, &cs_after) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "checksum after abort");
        return;
    }
    if (cs_before != cs_after) {
        delete_relation(&rel);
        txn_test_fail(name, "checksum changed after abort");
        return;
    }
    if (rel.num_tuples != tuples_before) {
        delete_relation(&rel);
        txn_test_fail(name, "tuple count changed after abort");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 0, &after0) != 0 || after0 != base0) {
        delete_relation(&rel);
        txn_test_fail(name, "row 0 reverted");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_write_write_conflict_rollback(void)
{
    const char *name = "write_write_conflict_rollback";
    relation_t rel;
    dataset_params_t params;
    txn_t *loser;
    txn_t *winner;
    row_t row;
    uint64_t cs_before = 0;
    uint64_t cs_after = 0;
    int64_t base0;
    int64_t base1;
    int64_t got0;
    int64_t got1;
    int rc;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 10, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_visible_checksum(&rel, &cs_before) != 0 ||
        txn_test_read_visible_amount(&rel, 0, &base0) != 0 ||
        txn_test_read_visible_amount(&rel, 1, &base1) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    loser = txn_begin(&rel);
    if (!loser) {
        delete_relation(&rel);
        txn_test_fail(name, "begin loser");
        return;
    }
    if (txn_read(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 0");
        return;
    }
    row.amount = base0 + 1000;
    if (txn_update(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 0");
        return;
    }
    if (txn_read(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 1");
        return;
    }
    row.amount = base1 + 2000;
    if (txn_update(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 1");
        return;
    }

    winner = txn_begin(&rel);
    if (!winner) {
        txn_abort(loser);
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "begin winner");
        return;
    }
    if (txn_read(winner, 0, &row) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner read row 0");
        return;
    }
    row.amount = base0 + 500;
    if (txn_update(winner, 0, &row) != TXN_OK ||
        txn_commit(winner) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner commit");
        return;
    }
    txn_free(winner);

    rc = txn_commit(loser);
    txn_free(loser);
    if (rc != TXN_ABORTED) {
        fprintf(stderr, "  loser commit rc=%d (expected %d)\n", rc,
                (int)TXN_ABORTED);
        delete_relation(&rel);
        txn_test_fail(name, "loser should abort on WW conflict");
        return;
    }

    if (txn_test_read_visible_amount(&rel, 0, &got0) != 0 || got0 != base0 + 500) {
        fprintf(stderr, "  row0 got=%lld expect=%lld\n", (long long)got0,
                (long long)(base0 + 500));
        delete_relation(&rel);
        txn_test_fail(name, "row 0 has winner write");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 1, &got1) != 0 || got1 != base1) {
        fprintf(stderr, "  row1 got=%lld expect=%lld (loser rolled back)\n",
                (long long)got1, (long long)base1);
        delete_relation(&rel);
        txn_test_fail(name, "row 1 unchanged (full txn rollback)");
        return;
    }
    if (txn_test_visible_checksum(&rel, &cs_after) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "checksum after conflict");
        return;
    }
    if (cs_before == cs_after) {
        delete_relation(&rel);
        txn_test_fail(name, "winner should change checksum");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_delete_then_update_ww_conflict(void)
{
    const char *name = "delete_then_update_ww_conflict";
    relation_t rel;
    dataset_params_t params;
    txn_t *loser;
    txn_t *winner;
    row_t row;
    uint64_t tuples_before;
    int64_t base0;
    int64_t base1;
    int rc;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 10, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    tuples_before = rel.num_tuples;
    if (txn_test_read_visible_amount(&rel, 0, &base0) != 0 ||
        txn_test_read_visible_amount(&rel, 1, &base1) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    loser = txn_begin(&rel);
    if (!loser) {
        delete_relation(&rel);
        txn_test_fail(name, "begin loser");
        return;
    }
    if (txn_read(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 0");
        return;
    }
    row.amount = base0 + 1000;
    if (txn_update(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 0");
        return;
    }
    if (txn_read(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 1");
        return;
    }
    row.amount = base1 + 2000;
    if (txn_update(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 1");
        return;
    }

    winner = txn_begin(&rel);
    if (!winner) {
        txn_abort(loser);
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "begin winner");
        return;
    }
    if (txn_delete(winner, 0) != TXN_OK || txn_commit(winner) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner delete commit");
        return;
    }
    txn_free(winner);

    rc = txn_commit(loser);
    txn_free(loser);
    if (rc != TXN_ABORTED) {
        delete_relation(&rel);
        txn_test_fail(name, "loser should abort on delete/update WW conflict");
        return;
    }

    if (relation_row_live(&rel, 0)) {
        delete_relation(&rel);
        txn_test_fail(name, "row 0 must stay deleted");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 1, &row.amount) != 0 ||
        row.amount != base1) {
        delete_relation(&rel);
        txn_test_fail(name, "row 1 unchanged (full txn rollback)");
        return;
    }
    if (rel.num_tuples != tuples_before - 1) {
        delete_relation(&rel);
        txn_test_fail(name, "tuple count after winner delete only");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_delete_then_delete_ww_conflict(void)
{
    const char *name = "delete_then_delete_ww_conflict";
    relation_t rel;
    dataset_params_t params;
    txn_t *loser;
    txn_t *winner;
    row_t row;
    uint64_t tuples_before;
    int rc;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 10, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    tuples_before = rel.num_tuples;

    loser = txn_begin(&rel);
    if (!loser) {
        delete_relation(&rel);
        txn_test_fail(name, "begin loser");
        return;
    }
    if (txn_read(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 0");
        return;
    }
    if (txn_delete(loser, 0) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser delete row 0");
        return;
    }
    if (txn_read(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 1");
        return;
    }
    if (txn_delete(loser, 1) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser delete row 1");
        return;
    }

    winner = txn_begin(&rel);
    if (!winner) {
        txn_abort(loser);
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "begin winner");
        return;
    }
    if (txn_delete(winner, 0) != TXN_OK || txn_commit(winner) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner delete commit");
        return;
    }
    txn_free(winner);

    rc = txn_commit(loser);
    txn_free(loser);
    if (rc != TXN_ABORTED) {
        delete_relation(&rel);
        txn_test_fail(name, "loser should abort on delete/delete WW conflict");
        return;
    }

    if (relation_row_live(&rel, 0)) {
        delete_relation(&rel);
        txn_test_fail(name, "row 0 must stay deleted");
        return;
    }
    if (!relation_row_live(&rel, 1)) {
        delete_relation(&rel);
        txn_test_fail(name, "row 1 must stay live (loser rolled back)");
        return;
    }
    if (rel.num_tuples != tuples_before - 1) {
        fprintf(stderr, "  tuples=%llu expect=%llu\n",
                (unsigned long long)rel.num_tuples,
                (unsigned long long)(tuples_before - 1));
        delete_relation(&rel);
        txn_test_fail(name, "tuple count must not double-decrement");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_update_then_delete_ww_conflict(void)
{
    const char *name = "update_then_delete_ww_conflict";
    relation_t rel;
    dataset_params_t params;
    txn_t *loser;
    txn_t *winner;
    row_t row;
    uint64_t tuples_before;
    int64_t base0;
    int64_t base1;
    int rc;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 10, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    tuples_before = rel.num_tuples;
    if (txn_test_read_visible_amount(&rel, 0, &base0) != 0 ||
        txn_test_read_visible_amount(&rel, 1, &base1) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    loser = txn_begin(&rel);
    if (!loser) {
        delete_relation(&rel);
        txn_test_fail(name, "begin loser");
        return;
    }
    if (txn_read(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 0");
        return;
    }
    row.amount = base0 + 1000;
    if (txn_update(loser, 0, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 0");
        return;
    }
    if (txn_read(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 1");
        return;
    }
    row.amount = base1 + 2000;
    if (txn_update(loser, 1, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 1");
        return;
    }

    winner = txn_begin(&rel);
    if (!winner) {
        txn_abort(loser);
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "begin winner");
        return;
    }
    if (txn_delete(winner, 0) != TXN_OK || txn_commit(winner) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner delete commit");
        return;
    }
    txn_free(winner);

    rc = txn_commit(loser);
    txn_free(loser);
    if (rc != TXN_ABORTED) {
        delete_relation(&rel);
        txn_test_fail(name, "loser should abort on update/delete WW conflict");
        return;
    }

    if (relation_row_live(&rel, 0)) {
        delete_relation(&rel);
        txn_test_fail(name, "row 0 must stay deleted");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 1, &row.amount) != 0 ||
        row.amount != base1) {
        delete_relation(&rel);
        txn_test_fail(name, "row 1 unchanged (full txn rollback)");
        return;
    }
    if (rel.num_tuples != tuples_before - 1) {
        delete_relation(&rel);
        txn_test_fail(name, "tuple count after winner delete only");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_insert_then_update_ww_conflict(void)
{
    const char *name = "insert_then_update_ww_conflict";
    relation_t rel;
    dataset_params_t params;
    txn_t *loser;
    txn_t *winner;
    row_t row;
    uint64_t new_row_id;
    uint64_t tuples_before;
    int64_t base2;
    int rc;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    tuples_before = rel.num_tuples;
    if (txn_test_read_visible_amount(&rel, 2, &base2) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    loser = txn_begin(&rel);
    if (!loser) {
        delete_relation(&rel);
        txn_test_fail(name, "begin loser");
        return;
    }
    if (txn_insert_gen(loser, &params, 424242u, &new_row_id) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser insert");
        return;
    }
    if (txn_read(loser, 2, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser read row 2");
        return;
    }
    row.amount = base2 + 3000;
    if (txn_update(loser, 2, &row) != TXN_OK) {
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "loser update row 2");
        return;
    }

    winner = txn_begin(&rel);
    if (!winner) {
        txn_abort(loser);
        txn_free(loser);
        delete_relation(&rel);
        txn_test_fail(name, "begin winner");
        return;
    }
    if (txn_read(winner, 2, &row) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner read row 2");
        return;
    }
    row.amount = base2 + 500;
    if (txn_update(winner, 2, &row) != TXN_OK || txn_commit(winner) != TXN_OK) {
        txn_abort(loser);
        txn_free(loser);
        txn_free(winner);
        delete_relation(&rel);
        txn_test_fail(name, "winner update commit");
        return;
    }
    txn_free(winner);

    rc = txn_commit(loser);
    txn_free(loser);
    if (rc != TXN_ABORTED) {
        delete_relation(&rel);
        txn_test_fail(name, "loser should abort on insert/update WW conflict");
        return;
    }

    if (txn_test_read_visible_amount(&rel, 2, &row.amount) != 0 ||
        row.amount != base2 + 500) {
        delete_relation(&rel);
        txn_test_fail(name, "row 2 has winner write");
        return;
    }
    if (rel.num_tuples != tuples_before) {
        fprintf(stderr, "  tuples=%llu expect=%llu new_row_id=%llu\n",
                (unsigned long long)rel.num_tuples,
                (unsigned long long)tuples_before,
                (unsigned long long)new_row_id);
        delete_relation(&rel);
        txn_test_fail(name, "loser insert must roll back with txn");
        return;
    }
    if (relation_row_live(&rel, new_row_id)) {
        delete_relation(&rel);
        txn_test_fail(name, "inserted row must not be visible after abort");
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_abort_atomicity(void)
{
    const char *name = "abort_atomicity";
    relation_t rel;
    dataset_params_t params;
    txn_t *t1;
    txn_t *t2;
    row_t row;
    uint64_t cs_before = 0;
    uint64_t cs_after = 0;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 100, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    {
        group_result_t *res =
            calloc((size_t)rel.num_groups, sizeof(group_result_t));
        if (!res || aggregate_visible(&rel, res) != 0 ||
            checksum_from_results(res, rel.num_groups, &cs_before) != 0) {
            free(res);
            delete_relation(&rel);
            txn_test_fail(name, "checksum before");
            return;
        }
        free(res);
    }

    t1 = txn_begin(&rel);
    if (!t1) {
        delete_relation(&rel);
        txn_test_fail(name, "begin t1");
        return;
    }
    if (txn_read(t1, 0, &row) != TXN_OK) {
        txn_abort(t1);
        txn_free(t1);
        delete_relation(&rel);
        txn_test_fail(name, "read row 0");
        return;
    }
    row.amount += 1000;
    if (txn_update(t1, 0, &row) != TXN_OK) {
        txn_abort(t1);
        txn_free(t1);
        delete_relation(&rel);
        txn_test_fail(name, "update");
        return;
    }
    if (txn_commit(t1) != TXN_OK) {
        txn_free(t1);
        delete_relation(&rel);
        txn_test_fail(name, "commit t1");
        return;
    }
    txn_free(t1);

    t2 = txn_begin(&rel);
    if (!t2) {
        delete_relation(&rel);
        txn_test_fail(name, "begin t2");
        return;
    }
    if (txn_delete(t2, 0) != TXN_OK) {
        txn_abort(t2);
        txn_free(t2);
        delete_relation(&rel);
        txn_test_fail(name, "delete");
        return;
    }
    txn_abort(t2);
    txn_free(t2);

    {
        group_result_t *res =
            calloc((size_t)rel.num_groups, sizeof(group_result_t));
        if (!res || aggregate_visible(&rel, res) != 0 ||
            checksum_from_results(res, rel.num_groups, &cs_after) != 0) {
            free(res);
            delete_relation(&rel);
            txn_test_fail(name, "checksum after abort");
            return;
        }
        free(res);
    }

    if (cs_before == cs_after) {
        delete_relation(&rel);
        txn_test_fail(name, "t1 commit should change checksum");
        return;
    }

    t2 = txn_begin(&rel);
    if (!t2) {
        delete_relation(&rel);
        txn_test_fail(name, "final begin");
        return;
    }
    if (txn_read(t2, 0, &row) != TXN_OK) {
        txn_free(t2);
        delete_relation(&rel);
        txn_test_fail(name, "row 0 missing after aborted delete");
        return;
    }
    txn_free(t2);
    delete_relation(&rel);
    txn_test_pass(name);
}

typedef struct {
    relation_t *rel;
    int ready;
    int done;
    pthread_mutex_t mu;
    pthread_cond_t cv;
} si_barrier_t;

static void *
si_writer_thread(void *arg)
{
    si_barrier_t *b = (si_barrier_t *)arg;
    txn_t *txn;
    row_t row;

    txn = txn_begin(b->rel);
    if (!txn)
        return NULL;

    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        return NULL;
    }

    pthread_mutex_lock(&b->mu);
    b->ready = 1;
    pthread_cond_broadcast(&b->cv);
    while (!b->done)
        pthread_cond_wait(&b->cv, &b->mu);
    pthread_mutex_unlock(&b->mu);

    row.amount = 999999;
    if (txn_update(txn, 0, &row) == TXN_OK)
        (void)txn_commit(txn);
    else
        txn_abort(txn);
    txn_free(txn);
    return NULL;
}

static void
test_snapshot_isolation(void)
{
    const char *name = "snapshot_isolation";
    relation_t rel;
    dataset_params_t params;
    txn_t *reader;
    row_t row;
    si_barrier_t bar;
    pthread_t tid;
    int64_t amount_at_snapshot;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 50, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    reader = txn_begin(&rel);
    if (!reader) {
        delete_relation(&rel);
        txn_test_fail(name, "reader begin");
        return;
    }
    if (txn_read(reader, 0, &row) != TXN_OK) {
        txn_free(reader);
        delete_relation(&rel);
        txn_test_fail(name, "reader read");
        return;
    }
    amount_at_snapshot = row.amount;

    memset(&bar, 0, sizeof(bar));
    pthread_mutex_init(&bar.mu, NULL);
    pthread_cond_init(&bar.cv, NULL);
    bar.rel = &rel;

    if (pthread_create(&tid, NULL, si_writer_thread, &bar) != 0) {
        pthread_mutex_destroy(&bar.mu);
        pthread_cond_destroy(&bar.cv);
        txn_free(reader);
        delete_relation(&rel);
        txn_test_fail(name, "pthread_create");
        return;
    }

    pthread_mutex_lock(&bar.mu);
    while (!bar.ready)
        pthread_cond_wait(&bar.cv, &bar.mu);
    if (txn_read(reader, 0, &row) != TXN_OK ||
        row.amount != amount_at_snapshot) {
        pthread_mutex_unlock(&bar.mu);
        bar.done = 1;
        pthread_cond_broadcast(&bar.cv);
        pthread_join(tid, NULL);
        txn_free(reader);
        delete_relation(&rel);
        pthread_mutex_destroy(&bar.mu);
        pthread_cond_destroy(&bar.cv);
        txn_test_fail(name, "reader saw uncommitted write");
        return;
    }
    bar.done = 1;
    pthread_cond_broadcast(&bar.cv);
    pthread_mutex_unlock(&bar.mu);

    pthread_join(tid, NULL);
    txn_free(reader);

    {
        txn_t *t = txn_begin(&rel);
        if (!t || txn_read(t, 0, &row) != TXN_OK ||
            row.amount != 999999) {
            if (t)
                txn_free(t);
            delete_relation(&rel);
            pthread_mutex_destroy(&bar.mu);
            pthread_cond_destroy(&bar.cv);
            txn_test_fail(name, "committed write not visible");
            return;
        }
        txn_free(t);
    }

    delete_relation(&rel);
    pthread_mutex_destroy(&bar.mu);
    pthread_cond_destroy(&bar.cv);
    txn_test_pass(name);
}

static void
test_map_max_noeviction(void)
{
    const char *name = "map_max_noeviction";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t new_row_id;
    uint64_t i;
    uint64_t reserve;

    txn_test_tests_run++;
    memset(&rel, 0, sizeof(rel));
    memset(&params, 0, sizeof(params));
    params.num_tuples = 100;
    params.num_groups = 10;
    params.map_max = params.num_tuples + 10;
    params.seed = 1u;
    params.nthreads = 1u;
    params.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    params.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    if (create_dataset(&rel, &params) != 0) {
        txn_test_fail(name, "create_dataset");
        return;
    }
    reserve = params.map_max - rel.num_tuples;
    if (relation_init_txn(&rel, &params) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "relation_init_txn");
        return;
    }

    for (i = 0; i < reserve; i++) {
        txn = txn_begin(&rel);
        if (!txn) {
            delete_relation(&rel);
            txn_test_fail(name, "txn_begin");
            return;
        }
        row_fill_for_insert(&row, &params, i);
        if (txn_insert_gen(txn, &params, 424242u, &new_row_id) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "insert before map_max");
            return;
        }
        if (txn_commit(txn) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "commit insert before map_max");
            return;
        }
        txn_free(txn);
    }

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "txn_begin after fill");
        return;
    }
    row_fill_for_insert(&row, &params, reserve);
    if (txn_insert(txn, &row) != TXN_NO_MEM) {
        txn_abort(txn);
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "expected TXN_NO_MEM at map_max");
        return;
    }
    txn_abort(txn);
    txn_free(txn);

    txn = txn_begin(&rel);
    if (!txn) {
        delete_relation(&rel);
        txn_test_fail(name, "txn_begin read");
        return;
    }
    if (txn_read(txn, 0, &row) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "read after map_max");
        return;
    }
    txn_free(txn);

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_insert_tail_row_id(void)
{
    const char *name = "insert_tail_row_id";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t tuples_before;
    uint64_t tail_id;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    tuples_before = rel.num_tuples;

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
    row_t expect;

    row_fill_for_insert(&expect, &params, 99u);
    if (txn_insert_gen(txn, &params, 99u, &tail_id) != TXN_OK ||
        txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        delete_relation(&rel);
        txn_test_fail(name, "insert commit");
        return;
    }
    txn_free(txn);

    if (rel.num_tuples != tuples_before + 1) {
        fprintf(stderr, "  tail_id=%llu tuples=%llu\n",
                (unsigned long long)tail_id,
                (unsigned long long)rel.num_tuples);
        delete_relation(&rel);
        txn_test_fail(name, "row_id or tuple count");
        return;
    }
    if (txn_test_read_visible_amount(&rel, tail_id, &row.amount) != 0 ||
        row.amount != expect.amount) {
        delete_relation(&rel);
        txn_test_fail(name, "read inserted");
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_version_chain_timeline(void)
{
    const char *name = "version_chain_timeline";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    txn_t *writer;
    txn_t *fresh;
    row_t row;
    int64_t base;
    int64_t snap;
    uint32_t u;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_read_visible_amount(&rel, 0, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }
    if (txn_read(holder, 0, &row) != TXN_OK) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder read");
        return;
    }
    snap = row.amount;

    for (u = 1; u <= 3; u++) {
        writer = txn_begin(&rel);
        if (!writer) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer begin");
            return;
        }
        if (txn_read(writer, 0, &row) != TXN_OK) {
            txn_free(writer);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer read");
            return;
        }
        row.amount = base + (int64_t)u * 100;
        if (txn_update(writer, 0, &row) != TXN_OK ||
            txn_commit(writer) != TXN_OK) {
            txn_free(writer);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "writer commit");
            return;
        }
        txn_free(writer);

        if (txn_read(holder, 0, &row) != TXN_OK || row.amount != snap) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "holder frozen");
            return;
        }

        fresh = txn_begin(&rel);
        if (!fresh) {
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "fresh begin");
            return;
        }
        if (txn_read(fresh, 0, &row) != TXN_OK ||
            row.amount != base + (int64_t)u * 100) {
            txn_free(fresh);
            txn_free(holder);
            delete_relation(&rel);
            txn_test_fail(name, "latest visible");
            return;
        }
        txn_abort(fresh);
        txn_free(fresh);
    }

    txn_abort(holder);
    txn_free(holder);
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_delete_visibility_timeline(void)
{
    const char *name = "delete_visibility_timeline";
    relation_t rel;
    dataset_params_t params;
    txn_t *holder;
    txn_t *writer;
    txn_t *fresh;
    row_t row;
    int64_t snap_amt;

    txn_test_tests_run++;
    if (txn_test_setup_base(&rel, &params, 20, 5) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    holder = txn_begin(&rel);
    if (!holder) {
        delete_relation(&rel);
        txn_test_fail(name, "holder begin");
        return;
    }
    if (txn_read(holder, 3, &row) != TXN_OK) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder read");
        return;
    }
    snap_amt = row.amount;

    writer = txn_begin(&rel);
    if (!writer) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "update begin");
        return;
    }
    if (txn_read(writer, 3, &row) != TXN_OK) {
        txn_free(writer);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "update read");
        return;
    }
    row.amount = 77777;
    if (txn_update(writer, 3, &row) != TXN_OK || txn_commit(writer) != TXN_OK) {
        txn_free(writer);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "update commit");
        return;
    }
    txn_free(writer);

    if (txn_read(holder, 3, &row) != TXN_OK || row.amount != snap_amt) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder before delete");
        return;
    }

    fresh = txn_begin(&rel);
    if (!fresh || txn_read(fresh, 3, &row) != TXN_OK || row.amount != 77777) {
        txn_free(fresh);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "latest before delete");
        return;
    }
    txn_abort(fresh);
    txn_free(fresh);

    writer = txn_begin(&rel);
    if (!writer) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "delete begin");
        return;
    }
    if (txn_delete(writer, 3) != TXN_OK || txn_commit(writer) != TXN_OK) {
        txn_free(writer);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "delete commit");
        return;
    }
    txn_free(writer);

    if (txn_read(holder, 3, &row) != TXN_OK || row.amount != snap_amt) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "holder after delete");
        return;
    }

    fresh = txn_begin(&rel);
    if (!fresh || txn_read(fresh, 3, &row) == TXN_OK) {
        txn_free(fresh);
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "latest after delete");
        return;
    }
    txn_abort(fresh);
    txn_free(fresh);

    if (relation_row_live(&rel, 3)) {
        txn_free(holder);
        delete_relation(&rel);
        txn_test_fail(name, "row still live");
        return;
    }

    txn_abort(holder);
    txn_free(holder);

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_capacity_grow_insert(void)
{
    const char *name = "capacity_grow_insert";
    relation_t rel;
    dataset_params_t params;
    txn_t *txn;
    row_t row;
    uint64_t i;
    uint64_t n_ins = 64;

    txn_test_tests_run++;
    memset(&rel, 0, sizeof(rel));
    memset(&params, 0, sizeof(params));
    params.num_tuples = 8;
    params.num_groups = 5;
    params.seed = 7u;
    params.nthreads = 1u;
    params.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    params.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;
    params.map_max = params.num_tuples + n_ins;

    if (create_dataset(&rel, &params) != 0) {
        txn_test_fail(name, "create_dataset");
        return;
    }
    if (relation_init_txn(&rel, &params) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "relation_init_txn");
        return;
    }
    if (col_store_seed(&rel, relation_latest_committed_ts(&rel)) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "col_store_seed");
        return;
    }

    for (i = 0; i < n_ins; i++) {
        txn = txn_begin(&rel);
        if (!txn) {
            delete_relation(&rel);
            txn_test_fail(name, "begin");
            return;
        }
        row_fill_for_insert(&row, &params, i);
        if (txn_insert(txn, &row) != TXN_OK || txn_commit(txn) != TXN_OK) {
            txn_free(txn);
            delete_relation(&rel);
            txn_test_fail(name, "insert commit");
            return;
        }
        txn_free(txn);
    }

    if (rel.capacity < rel.num_tuples) {
        delete_relation(&rel);
        txn_test_fail(name, "capacity grew");
        return;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_single_thread_deterministic(void)
{
    const char *name = "single_thread_deterministic";
    relation_t rel1;
    relation_t rel2;
    dataset_params_t params;
    txn_workload_stats_t st;
    uint64_t cs1 = 0;
    uint64_t cs2 = 0;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel1, &params) != 0) {
        txn_test_fail(name, "setup rel1");
        return;
    }
    if (txn_test_run_workload(&rel1, &params, 800, 1, 99u, &st, &cs1) != 0) {
        delete_relation(&rel1);
        txn_test_fail(name, "workload rel1");
        return;
    }
    delete_relation(&rel1);

    if (txn_test_setup_col_base(&rel2, &params) != 0) {
        txn_test_fail(name, "setup rel2");
        return;
    }
    if (txn_test_run_workload(&rel2, &params, 800, 1, 99u, &st, &cs2) != 0) {
        delete_relation(&rel2);
        txn_test_fail(name, "workload rel2");
        return;
    }
    if (cs1 != cs2) {
        fprintf(stderr, "  cs1=0x%llx cs2=0x%llx\n", (unsigned long long)cs1,
                (unsigned long long)cs2);
        delete_relation(&rel2);
        txn_test_fail(name, "checksum differs across identical 1-thread runs");
        return;
    }
    if (!txn_test_check_col_workflow(&rel2, name)) {
        delete_relation(&rel2);
        return;
    }
    delete_relation(&rel2);
    txn_test_pass(name);
}

int
main(int argc, char **argv)
{
    int ww_only = 0;

    if (argc > 1 && strcmp(argv[1], "ww_conflict") == 0)
        ww_only = 1;

    printf("=== txn_snapshot_test%s ===\n",
           ww_only ? " (ww_conflict only)" : "");

    if (ww_only) {
        printf("-- write-write conflict (delete/update/insert) --\n\n");
        test_delete_then_update_ww_conflict();
        test_delete_then_delete_ww_conflict();
        test_update_then_delete_ww_conflict();
        test_insert_then_update_ww_conflict();
        printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
               txn_test_tests_failed);
        return txn_test_tests_failed ? 1 : 0;
    }

    /* 黑盒：txn API + 可见聚合 checksum，不读列存内部状态 */
    printf("-- client contract (black-box) --\n\n");

    test_empty_write_set_commit();
    test_snapshot_persistence();
    test_own_write_replace();
    test_multi_op_commit();
    test_multi_op_abort();
    test_write_write_conflict_rollback();
    test_delete_then_update_ww_conflict();
    test_delete_then_delete_ww_conflict();
    test_update_then_delete_ww_conflict();
    test_insert_then_update_ww_conflict();
    test_abort_atomicity();
    test_snapshot_isolation();
    test_map_max_noeviction();
    test_insert_tail_row_id();

    /* 灰盒：txn SI 时间线 + workload 终态 col 路径校验 */
    printf("\n-- oracle (gray-box) --\n\n");

    test_version_chain_timeline();
    test_delete_visibility_timeline();
    test_capacity_grow_insert();
    test_single_thread_deterministic();

    printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
           txn_test_tests_failed);
    return txn_test_tests_failed ? 1 : 0;
}

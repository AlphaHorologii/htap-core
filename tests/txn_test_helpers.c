/**
 * @file txn_test_helpers.c
 * @brief Shared oracle helpers for txn correctness test suites.
 */
#include "txn_test_helpers.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "col_delta.h"
#include "col_store.h"
#include "htap_core.h"
#include "row_gen.h"
#include "txn_internal.h"

int txn_test_tests_run;
int txn_test_tests_failed;

void
txn_test_fail(const char *name, const char *msg)
{
    txn_test_tests_failed++;
    fprintf(stderr, "FAIL [%s]: %s\n", name, msg);
}

void
txn_test_pass(const char *name)
{
    printf("PASS [%s]\n", name);
}

int
txn_test_results_equal(const group_result_t *a, const group_result_t *b,
                       uint64_t num_groups)
{
    uint64_t g;

    for (g = 0; g < num_groups; g++) {
        if (a[g].sum_amount != b[g].sum_amount ||
            a[g].sum_quantity != b[g].sum_quantity ||
            a[g].count != b[g].count ||
            a[g].sum_score != b[g].sum_score ||
            a[g].avg_score != b[g].avg_score)
            return 0;
    }
    return 1;
}

int
txn_test_row_aggregate_latest(const relation_t *rel, group_result_t *results)
{
    txn_t *txn;
    int rv;

    if (!rel || !results)
        return -1;

    txn = txn_begin((relation_t *)rel);
    if (!txn)
        return -1;
    rv = txn_aggregate(txn, results);
    txn_abort(txn);
    txn_free(txn);
    return rv;
}

int
txn_test_col_aggregate_maybe_row(const relation_t *rel, uint64_t read_ts,
                                 group_result_t *results)
{
    int rv;
    (void)read_ts;

    rv = col_aggregate_visible(rel, results);
    if (rv == COL_BUSY_ROW_FALLBACK)
        return 0;
    if (rv == COL_ERR_MERGE_BUSY)
        return txn_test_row_aggregate_latest(rel, results);
    return rv;
}

int
txn_test_col_row_matches_buffer(const relation_t *rel, uint64_t row_id)
{
    txn_t *txn;
    row_t buf;
    row_t row;

    if (col_store_read_buffer(rel, row_id, &buf) != 0)
        return 0;

    txn = txn_begin((relation_t *)rel);
    if (!txn)
        return 0;
    if (txn_read(txn, row_id, &row) != TXN_OK) {
        txn_abort(txn);
        txn_free(txn);
        return 0;
    }
    txn_abort(txn);
    txn_free(txn);

    return buf.group_key == row.group_key && buf.amount == row.amount &&
           buf.quantity == row.quantity && buf.score == row.score;
}

uint64_t
txn_test_count_col_stable(const relation_t *rel)
{
    uint64_t bound;
    uint64_t rid;
    uint64_t n = 0;

    bound = col_store_seed_bound(rel);
    for (rid = 0; rid < bound; rid++) {
        if (col_row_stable(rel, rid))
            n++;
    }
    return n;
}

int
txn_test_check_col_overlay(relation_t *rel, const char *name)
{
    group_result_t *ref;
    group_result_t *col;

    if (!rel->col_store)
        return 1;

    ref = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    col = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    if (!ref || !col) {
        free(ref);
        free(col);
        txn_test_fail(name, "calloc col overlay results");
        return 0;
    }

    if (txn_test_row_aggregate_latest(rel, ref) != 0) {
        txn_test_fail(name, "txn_aggregate reference");
        free(ref);
        free(col);
        return 0;
    }
    if (txn_test_col_aggregate_maybe_row(rel, 0, col) != 0) {
        txn_test_fail(name, "col_aggregate overlay");
        free(ref);
        free(col);
        return 0;
    }
    if (!txn_test_results_equal(ref, col, rel->num_groups)) {
        txn_test_fail(name, "col overlay vs txn_aggregate");
        free(ref);
        free(col);
        return 0;
    }

    free(ref);
    free(col);
    return 1;
}

int
txn_test_check_col_after_merge(relation_t *rel, const char *name)
{
    group_result_t *ref;
    group_result_t *col;

    if (!rel->col_store)
        return 1;

    ref = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    col = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    if (!ref || !col) {
        free(ref);
        free(col);
        txn_test_fail(name, "calloc col merge results");
        return 0;
    }

    if (txn_test_row_aggregate_latest(rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(rel, 0, col) != 0) {
        txn_test_fail(name, "aggregate after merge");
        free(ref);
        free(col);
        return 0;
    }
    if (!txn_test_results_equal(ref, col, rel->num_groups)) {
        txn_test_fail(name, "col aggregate after merge");
        free(ref);
        free(col);
        return 0;
    }

    free(ref);
    free(col);
    return 1;
}

int
txn_test_check_aggregate_paths_ex(relation_t *rel, const char *name,
                                  int include_col)
{
    group_result_t *ref;
    group_result_t *col_res;
    uint64_t cs_ref = 0;
    uint64_t cs_col = 0;
    int ok = 1;

    ref = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    col_res = (group_result_t *)calloc((size_t)rel->num_groups,
                                       sizeof(group_result_t));
    if (!ref || !col_res) {
        free(ref);
        free(col_res);
        txn_test_fail(name, "calloc results");
        return 0;
    }

    if (aggregate_visible(rel, ref) != 0) {
        txn_test_fail(name, "aggregate_visible");
        ok = 0;
        goto out;
    }

    if (rel->col_store && include_col) {
        if (txn_test_col_aggregate_maybe_row(rel, 0, col_res) != 0) {
            txn_test_fail(name, "col_aggregate");
            ok = 0;
            goto out;
        }
        if (!txn_test_results_equal(ref, col_res, rel->num_groups)) {
            txn_test_fail(name, "col vs visible aggregate");
            ok = 0;
            goto out;
        }
    }

    if (checksum_from_results(ref, rel->num_groups, &cs_ref) != 0) {
        txn_test_fail(name, "checksum");
        ok = 0;
        goto out;
    }
    if (include_col && rel->col_store &&
        checksum_from_results(col_res, rel->num_groups, &cs_col) != 0) {
        txn_test_fail(name, "checksum col");
        ok = 0;
        goto out;
    }
    if (include_col && rel->col_store && cs_ref != cs_col) {
        fprintf(stderr,
                "  checksum mismatch ref=0x%llx col=0x%llx\n",
                (unsigned long long)cs_ref, (unsigned long long)cs_col);
        txn_test_fail(name, "checksum col equality");
        ok = 0;
    }

out:
    free(ref);
    free(col_res);
    return ok;
}

int
txn_test_check_col_workflow(relation_t *rel, const char *name)
{
    if (!txn_test_check_col_overlay(rel, name))
        return 0;
    if (!txn_test_check_col_after_merge(rel, name))
        return 0;
    return txn_test_check_aggregate_paths_ex(rel, name, 0);
}

int
txn_test_visible_checksum(const relation_t *rel, uint64_t *out)
{
    group_result_t *res;

    if (!out)
        return -1;
    res = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    if (!res)
        return -1;
    if (aggregate_visible(rel, res) != 0 ||
        checksum_from_results(res, rel->num_groups, out) != 0) {
        free(res);
        return -1;
    }
    free(res);
    return 0;
}

int
txn_test_read_visible_amount(relation_t *rel, uint64_t row_id, int64_t *amount)
{
    txn_t *txn;
    row_t row;

    if (!amount)
        return -1;
    txn = txn_begin(rel);
    if (!txn)
        return -1;
    if (txn_read(txn, row_id, &row) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    *amount = row.amount;
    txn_free(txn);
    return 0;
}

int
txn_test_setup_base_map(relation_t *rel, dataset_params_t *params,
                        uint64_t tuples, uint64_t groups, uint64_t map_max)
{
    memset(rel, 0, sizeof(*rel));
    memset(params, 0, sizeof(*params));
    params->num_tuples = tuples;
    params->num_groups = groups;
    params->map_max = map_max ? map_max
                              : (tuples + (uint64_t)HTAP_ROW_MAP_MIN_SLOTS);
    params->zipf_skew = 1.5;
    params->seed = 42u;
    params->nthreads = 4u;
    params->amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    params->quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;
    if (create_dataset(rel, params) != 0)
        return -1;
    if (relation_init_txn(rel, params) != 0) {
        delete_relation(rel);
        return -1;
    }
    return 0;
}

int
txn_test_setup_base(relation_t *rel, dataset_params_t *params,
                    uint64_t tuples, uint64_t groups)
{
    return txn_test_setup_base_map(rel, params, tuples, groups, 0);
}

int
txn_test_commit_single_update(relation_t *rel, uint64_t row_id)
{
    txn_t *txn;
    row_t row;

    if (!rel || relation_next_row_id_load(rel) == 0)
        return -1;

    if (row_id >= relation_next_row_id_load(rel))
        row_id %= relation_next_row_id_load(rel);

    txn = txn_begin(rel);
    if (!txn)
        return -1;
    if (txn_read(txn, row_id, &row) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    row.amount += 1;
    if (txn_update(txn, row_id, &row) != TXN_OK ||
        txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    txn_free(txn);
    return 0;
}

static void
txn_test_default_params(const relation_t *rel, dataset_params_t *dp)
{
    memset(dp, 0, sizeof(*dp));
    dp->num_tuples = relation_next_row_id_load(rel);
    dp->num_groups = rel->num_groups;
    dp->zipf_skew = 1.5;
    dp->seed = 42u;
    dp->amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    dp->quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;
}

static int
txn_test_commit_single_iud(relation_t *rel, const dataset_params_t *dp,
                           unsigned seq)
{
    txn_t *txn;
    unsigned kind = seq % 3u;
    int ok = 0;

    if (!rel || !dp || relation_next_row_id_load(rel) == 0)
        return -1;

    txn = txn_begin(rel);
    if (!txn)
        return -1;

    if (kind == 0u) {
        row_t row;
        uint64_t bound = relation_next_row_id_load(rel);
        uint64_t span = bound > 4096 ? 4096 : bound;
        uint64_t base = bound > span ? bound - span : 0;
        uint64_t off;

        for (off = 0; off < span; off++) {
            uint64_t rid = base + ((off + (uint64_t)seq) % span);

            if (txn_read(txn, rid, &row) != TXN_OK)
                continue;
            row.amount += 1;
            if (txn_update(txn, rid, &row) == TXN_OK) {
                ok = 1;
                break;
            }
        }
    } else if (kind == 1u) {
        uint64_t bound = relation_next_row_id_load(rel);
        uint64_t span = bound > 4096 ? 4096 : bound;
        uint64_t base = bound > span ? bound - span : 0;
        uint64_t off;

        for (off = 0; off < span; off++) {
            uint64_t rid = base + ((off + (uint64_t)seq * 17u) % span);

            if (!relation_row_live(rel, rid))
                continue;
            if (txn_delete(txn, rid) == TXN_OK) {
                ok = 1;
                break;
            }
        }
    } else {
        uint64_t ins_ix = relation_next_row_id_load(rel) + (uint64_t)seq + 1u;

        if (txn_insert_gen(txn, dp, ins_ix, NULL) == TXN_OK)
            ok = 1;
    }

    if (!ok) {
        txn_abort(txn);
        txn_free(txn);
        return -1;
    }
    if (txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    txn_free(txn);
    return 0;
}

int
txn_test_run_tp_txns(relation_t *rel, const dataset_params_t *dp,
                     unsigned n)
{
    dataset_params_t local;
    unsigned i;

    if (!rel)
        return -1;
    if (!dp) {
        txn_test_default_params(rel, &local);
        dp = &local;
    }
    for (i = 0; i < n; i++) {
        if (txn_test_commit_single_iud(rel, dp, i) != 0)
            return -1;
    }
    return 0;
}

int
txn_test_bootstrap_timestamps(relation_t *rel, uint64_t target_latest_ts)
{
    if (!rel)
        return -1;
    return relation_bootstrap_timestamps(rel, target_latest_ts);
}

int
txn_test_setup_col_base(relation_t *rel, dataset_params_t *params)
{
    uint64_t seed_ts;

    if (txn_test_setup_base_map(rel, params, TXN_TEST_COL_BASE_TUPLES,
                                TXN_TEST_COL_BASE_GROUPS,
                                TXN_TEST_COL_BASE_TUPLES +
                                    TXN_TEST_COL_BASE_TUPLES / 2) != 0)
        return -1;

    seed_ts = relation_latest_committed_ts(rel);
    if (col_store_seed(rel, seed_ts) != 0) {
        delete_relation(rel);
        return -1;
    }
    return 0;
}

void
txn_test_fill_workload(txn_workload_params_t *wp, const dataset_params_t *dp,
                       uint64_t txn_count, unsigned seed)
{
    memset(wp, 0, sizeof(*wp));
    wp->txn_count = txn_count;
    wp->mix_insert = 0.3;
    wp->mix_update = 0.6;
    wp->mix_delete = 0.1;
    wp->txn_ops_min = 1;
    wp->txn_ops_max = 4;
    wp->zipf_skew = dp->zipf_skew;
    wp->seed = seed;
    wp->row_gen = *dp;
}

int
txn_test_run_workload(relation_t *rel, const dataset_params_t *dp,
                      uint64_t txn_count, uint32_t nthreads, unsigned seed,
                      txn_workload_stats_t *stats, uint64_t *checksum_out)
{
    txn_workload_params_t wp;
    group_result_t *res;

    txn_test_fill_workload(&wp, dp, txn_count, seed);
    if (run_txn_workload(rel, &wp, nthreads, stats) != 0)
        return -1;

    res = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    if (!res)
        return -1;

    if (aggregate_visible(rel, res) != 0) {
        free(res);
        return -1;
    }
    if (checksum_out &&
        checksum_from_results(res, rel->num_groups, checksum_out) != 0) {
        free(res);
        return -1;
    }
    free(res);
    return 0;
}

int
txn_test_col_matches_oracle_latest(const relation_t *rel)
{
    txn_t *txn;
    int rv;

    if (!rel)
        return -1;

    txn = txn_begin((relation_t *)rel);
    if (!txn)
        return -1;
    rv = txn_test_col_matches_oracle_txn(rel, txn);
    txn_abort(txn);
    txn_free(txn);
    return rv;
}

int
txn_test_drive_auto_merge(relation_t *rel)
{
    txn_t *guard;
    group_result_t *tmp;
    dataset_params_t dp;

    if (!rel || rel->num_groups == 0)
        return -1;

    txn_test_default_params(rel, &dp);
    if (txn_test_run_tp_txns(rel, &dp, TXN_TEST_TS_BOOTSTRAP) != 0)
        return -1;

    guard = txn_begin(rel);
    if (!guard)
        return -1;

    for (;;) {
        uint64_t before = col_store_base_ts(rel);
        int mrv;

        if (col_store_base_ts(rel) >= txn_read_ts(guard))
            break;
        mrv = maybe_auto_col_merge(rel);
        if (mrv != COL_OK)
            return -1;
        if (col_store_base_ts(rel) == before)
            break;
    }

    tmp = (group_result_t *)calloc((size_t)rel->num_groups, sizeof(*tmp));
    if (!tmp) {
        txn_abort(guard);
        txn_free(guard);
        return -1;
    }

    if (aggregate_visible(rel, tmp) != 0) {
        free(tmp);
        txn_abort(guard);
        txn_free(guard);
        return -1;
    }

    free(tmp);
    txn_abort(guard);
    txn_free(guard);
    return 0;
}

int
txn_test_col_matches_oracle_txn(const relation_t *rel, txn_t *txn)
{
    group_result_t *ref;
    group_result_t *col;
    int rv;

    if (!rel || !txn)
        return -1;

    ref = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    col = (group_result_t *)calloc((size_t)rel->num_groups,
                                   sizeof(group_result_t));
    if (!ref || !col) {
        free(ref);
        free(col);
        return -1;
    }

    if (txn_aggregate(txn, ref) != 0) {
        free(ref);
        free(col);
        return -1;
    }

    rv = col_aggregate_txn(rel, txn, col);
    if (rv == COL_BUSY_ROW_FALLBACK || rv == COL_ERR_MERGE_BUSY) {
        free(ref);
        free(col);
        return 1;
    }
    if (rv != COL_OK) {
        free(ref);
        free(col);
        return -1;
    }

    rv = txn_test_results_equal(ref, col, rel->num_groups) ? 0 : -1;
    free(ref);
    free(col);
    return rv;
}

int
txn_test_commit_update_amount(relation_t *rel, uint64_t row_id,
                              int64_t new_amount)
{
    txn_t *txn;
    row_t row;

    txn = txn_begin(rel);
    if (!txn)
        return -1;
    if (txn_read(txn, row_id, &row) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    row.amount = new_amount;
    if (txn_update(txn, row_id, &row) != TXN_OK ||
        txn_commit(txn) != TXN_OK) {
        txn_free(txn);
        return -1;
    }
    txn_free(txn);
    return 0;
}

uint32_t
txn_test_xorshift32(uint32_t *state)
{
    uint32_t x = *state;

    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x ? x : 2463534242u;
    return x;
}

static uint64_t
stress_pick_row_id(const relation_t *rel, uint32_t *rng)
{
    uint64_t cap = relation_next_row_id_load(rel);

    if (cap == 0)
        return 0;
    if ((txn_test_xorshift32(rng) & 3u) == 0u) {
        uint64_t hot = cap / 10;

        if (hot < 1)
            hot = 1;
        return (uint64_t)(txn_test_xorshift32(rng) % (uint32_t)hot);
    }
    return (uint64_t)(txn_test_xorshift32(rng) % (uint32_t)cap);
}

static void
stress_run_one_txn(txn_test_mt_multi_op_ctx_t *ctx, uint32_t thread_id,
                   uint32_t *rng, uint64_t txn_seq)
{
    relation_t *rel = ctx->rel;
    txn_t *txn;
    uint32_t n_ops;
    uint32_t o;
    int any_write = 0;

    txn = txn_begin(rel);
    if (!txn)
        return;

    n_ops = ctx->ops_min +
            (txn_test_xorshift32(rng) % (ctx->ops_max - ctx->ops_min + 1u));

    for (o = 0; o < n_ops; o++) {
        uint32_t pick = txn_test_xorshift32(rng) % 1000u;
        int rc = TXN_OK;

        if (pick < 250u) {
            row_t row;
            uint64_t ins_ix = relation_next_row_id_load(rel) + (uint64_t)thread_id * 1000000u +
                              txn_seq * 16u + (uint64_t)o;

            row_fill_uniform(&row, &ctx->params, ins_ix);
            rc = txn_insert(txn, &row);
            if (rc == TXN_OK)
                any_write = 1;
        } else if (pick < 850u) {
            row_t row;
            uint64_t rid = stress_pick_row_id(rel, rng);

            if (txn_read(txn, rid, &row) == TXN_OK) {
                row_fill_measures(&row, &ctx->params,
                                  rid + thread_id + txn_seq + o);
                rc = txn_update(txn, rid, &row);
                if (rc == TXN_OK)
                    any_write = 1;
            }
        } else {
            uint64_t rid = stress_pick_row_id(rel, rng);

            rc = txn_delete(txn, rid);
            if (rc == TXN_OK)
                any_write = 1;
        }

        if (rc == TXN_OK)
            atomic_fetch_add_explicit(&ctx->ops_done, 1, memory_order_relaxed);
    }

    if (!any_write) {
        txn_abort(txn);
        txn_free(txn);
        atomic_fetch_add_explicit(&ctx->aborted, 1, memory_order_relaxed);
        return;
    }

    if (txn_commit(txn) == TXN_OK)
        atomic_fetch_add_explicit(&ctx->committed, 1, memory_order_relaxed);
    else
        atomic_fetch_add_explicit(&ctx->aborted, 1, memory_order_relaxed);
    txn_free(txn);
}

void *
txn_test_stress_mt_multi_op_thread(void *arg)
{
    txn_test_mt_multi_op_thread_arg_t *ta =
        (txn_test_mt_multi_op_thread_arg_t *)arg;
    txn_test_mt_multi_op_ctx_t *ctx = ta->shared;
    uint32_t rng = ta->seed;
    uint64_t t;

    for (t = 0; t < ctx->txn_per_thread; t++)
        stress_run_one_txn(ctx, ta->thread_id, &rng, t);
    return NULL;
}

void *
txn_test_merge_busy_thread(void *arg)
{
    txn_test_merge_busy_ctx_t *c = (txn_test_merge_busy_ctx_t *)arg;

    c->rc = maybe_auto_col_merge(c->rel);
    return NULL;
}

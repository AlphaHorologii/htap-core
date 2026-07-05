/**
 * @file txn_concurrent_test.c
 * @brief Concurrent MVCC + column-store (black-box / gray-box / white-box).
 *
 * Test layers:
 *   黑盒 — 并发下长快照 txn_read SI，不混 col 漂移判定。
 *   灰盒 — COV、multithread workload、冻结 col oracle、stress 终态 check_col_workflow。
 *   白盒 — merge_busy / barrier 确定性时序与 COL_ERR_MERGE_BUSY 行为。
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <sched.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "col_store.h"
#include "generator.h"
#include "htap_core.h"
#include "txn.h"
#include "txn_test_helpers.h"

typedef struct {
    relation_t *rel;
    _Atomic int stop;
    _Atomic uint64_t verify_ok;
    _Atomic uint64_t verify_fail;
    _Atomic uint64_t merge_busy_fallback;
} cov_ctx_t;

typedef struct {
    relation_t *rel;
    const dataset_params_t *params;
    uint64_t txn_start;
    uint64_t txn_count;
    unsigned seed;
} writer_arg_t;

typedef struct {
    relation_t *rel;
    cov_ctx_t *cov;
    unsigned interval_us;
} merger_arg_t;

typedef struct {
    relation_t *rel;
    _Atomic int stop;
    unsigned hold_us;
    _Atomic int snapshot_drift;
} snapshot_holder_arg_t;

typedef struct {
    relation_t *rel;
    cov_ctx_t *cov;
    unsigned hold_us;
    _Atomic int snapshot_drift;
    _Atomic int oracle_fail;
} snapshot_col_oracle_arg_t;

typedef struct {
    relation_t *rel;
    pthread_barrier_t *barrier;
    int64_t new_amount;
} merge_busy_barrier_writer_arg_t;

typedef struct {
    relation_t *rel;
    pthread_barrier_t *barrier;
    txn_test_merge_busy_ctx_t *mctx;
} merge_busy_barrier_merger_arg_t;

static void *
cov_thread(void *arg)
{
    cov_ctx_t *ctx = (cov_ctx_t *)arg;

    while (!atomic_load_explicit(&ctx->stop, memory_order_acquire)) {
        txn_t *txn;
        int rv;

        txn = txn_begin(ctx->rel);
        if (!txn) {
            sched_yield();
            continue;
        }

        rv = txn_test_col_matches_oracle_txn(ctx->rel, txn);
        txn_abort(txn);
        txn_free(txn);

        if (rv == 1) {
            atomic_fetch_add_explicit(&ctx->merge_busy_fallback, 1,
                                      memory_order_relaxed);
            sched_yield();
            continue;
        }

        if (rv != 0)
            atomic_fetch_add_explicit(&ctx->verify_fail, 1,
                                      memory_order_relaxed);
        else
            atomic_fetch_add_explicit(&ctx->verify_ok, 1,
                                      memory_order_relaxed);
        sched_yield();
    }
    return NULL;
}

static void *
writer_thread(void *arg)
{
    writer_arg_t *wa = (writer_arg_t *)arg;
    txn_workload_ctx_t *wctx;
    txn_workload_params_t wp;
    uint64_t t;

    wctx = txn_workload_ctx_alloc();
    if (!wctx)
        return NULL;

    txn_test_fill_workload(&wp, wa->params, wa->txn_start + wa->txn_count,
                           wa->seed);

    for (t = 0; t < wa->txn_count; t++) {
        txn_workload_result_t result;

        (void)txn_run_workload_txn(wa->rel, &wp, wa->txn_start + t, wctx,
                                   &result);
    }

    txn_workload_ctx_free(wctx);
    return NULL;
}

static void *
merger_thread(void *arg)
{
    merger_arg_t *ma = (merger_arg_t *)arg;

    while (!atomic_load_explicit(&ma->cov->stop, memory_order_acquire)) {
        if (maybe_auto_col_merge(ma->rel) == COL_ERR_MERGE_BUSY)
            atomic_fetch_add_explicit(&ma->cov->merge_busy_fallback, 1,
                                      memory_order_relaxed);
        usleep(ma->interval_us);
    }
    return NULL;
}

static void *
snapshot_holder_thread(void *arg)
{
    snapshot_holder_arg_t *ha = (snapshot_holder_arg_t *)arg;
    txn_t *txn;
    row_t row;
    int64_t snap[32];
    uint64_t rid;
    unsigned elapsed = 0;
    unsigned step_us = 10000;

    txn = txn_begin(ha->rel);
    if (!txn)
        return NULL;

    for (rid = 0; rid < 32; rid++) {
        if (txn_read(txn, rid, &row) != TXN_OK) {
            txn_free(txn);
            return NULL;
        }
        snap[rid] = row.amount;
    }

    while (elapsed < ha->hold_us &&
           !atomic_load_explicit(&ha->stop, memory_order_acquire)) {
        for (rid = 0; rid < 32; rid++) {
            if (txn_read(txn, rid, &row) != TXN_OK ||
                row.amount != snap[rid]) {
                atomic_store_explicit(&ha->snapshot_drift, 1,
                                      memory_order_relaxed);
                goto done;
            }
        }

        usleep(step_us);
        elapsed += step_us;
    }

done:
    txn_free(txn);
    return NULL;
}

static void *
snapshot_col_oracle_holder_thread(void *arg)
{
    snapshot_col_oracle_arg_t *ha = (snapshot_col_oracle_arg_t *)arg;
    txn_t *txn;
    row_t row;
    int64_t snap[32];
    group_result_t *frozen_col;
    group_result_t *frozen_ref;
    group_result_t *cur_col;
    group_result_t *cur_ref;
    uint64_t rid;
    unsigned elapsed = 0;
    unsigned step_us = 10000;
    int col_rv;

    txn = txn_begin(ha->rel);
    if (!txn)
        return NULL;

    frozen_col = (group_result_t *)calloc((size_t)ha->rel->num_groups,
                                          sizeof(group_result_t));
    frozen_ref = (group_result_t *)calloc((size_t)ha->rel->num_groups,
                                          sizeof(group_result_t));
    cur_col = (group_result_t *)calloc((size_t)ha->rel->num_groups,
                                       sizeof(group_result_t));
    cur_ref = (group_result_t *)calloc((size_t)ha->rel->num_groups,
                                       sizeof(group_result_t));
    if (!frozen_col || !frozen_ref || !cur_col || !cur_ref) {
        free(frozen_col);
        free(frozen_ref);
        free(cur_col);
        free(cur_ref);
        txn_free(txn);
        return NULL;
    }

    if (txn_aggregate(txn, frozen_ref) != 0 ||
        col_aggregate_txn(ha->rel, txn, frozen_col) == COL_ERR) {
        atomic_store_explicit(&ha->oracle_fail, 1, memory_order_relaxed);
        goto done;
    }

    for (rid = 0; rid < 32 && rid < relation_next_row_id_load(ha->rel); rid++) {
        if (txn_read(txn, rid, &row) != TXN_OK) {
            goto done;
        }
        snap[rid] = row.amount;
    }

    while (elapsed < ha->hold_us &&
           !atomic_load_explicit(&ha->cov->stop, memory_order_acquire)) {
        if (txn_aggregate(txn, cur_ref) != 0) {
            atomic_store_explicit(&ha->oracle_fail, 1, memory_order_relaxed);
        } else {
            col_rv = col_aggregate_txn(ha->rel, txn, cur_col);
            if (col_rv == COL_OK || col_rv == COL_BUSY_ROW_FALLBACK) {
                if (!txn_test_results_equal(frozen_ref, cur_ref,
                                            ha->rel->num_groups) ||
                    !txn_test_results_equal(frozen_col, cur_col,
                                            ha->rel->num_groups))
                    atomic_store_explicit(&ha->oracle_fail, 1,
                                          memory_order_relaxed);
            } else if (col_rv != COL_ERR_MERGE_BUSY) {
                atomic_store_explicit(&ha->oracle_fail, 1,
                                      memory_order_relaxed);
            }
        }

        for (rid = 0; rid < 32 && rid < relation_next_row_id_load(ha->rel); rid++) {
            if (txn_read(txn, rid, &row) != TXN_OK ||
                row.amount != snap[rid]) {
                atomic_store_explicit(&ha->snapshot_drift, 1,
                                      memory_order_relaxed);
                goto done;
            }
        }

        usleep(step_us);
        elapsed += step_us;
    }

done:
    free(frozen_col);
    free(frozen_ref);
    free(cur_col);
    free(cur_ref);
    txn_free(txn);
    return NULL;
}

static void *
merge_busy_barrier_writer_thread(void *arg)
{
    merge_busy_barrier_writer_arg_t *wa =
        (merge_busy_barrier_writer_arg_t *)arg;

    pthread_barrier_wait(wa->barrier);
    (void)txn_test_commit_update_amount(wa->rel, 10, wa->new_amount);
    return NULL;
}

static void *
merge_busy_barrier_merger_thread(void *arg)
{
    merge_busy_barrier_merger_arg_t *ma =
        (merge_busy_barrier_merger_arg_t *)arg;

    pthread_barrier_wait(ma->barrier);
    ma->mctx->rc = maybe_auto_col_merge(ma->rel);
    return NULL;
}

static int
run_cov_oltp(const char *name, uint32_t n_writers, uint64_t txns_per_writer,
             int with_merger, unsigned merger_interval_us)
{
    relation_t rel;
    dataset_params_t params;
    cov_ctx_t cov;
    pthread_t cov_tid;
    pthread_t writer_tids[8];
    pthread_t merger_tid;
    writer_arg_t wargs[8];
    merger_arg_t marg;
    uint32_t i;
    uint64_t fails;
    uint64_t oks;

    if (n_writers > 8)
        return -1;

    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return -1;
    }

    memset(&cov, 0, sizeof(cov));
    cov.rel = &rel;
    atomic_init(&cov.stop, 0);
    atomic_init(&cov.verify_ok, 0);
    atomic_init(&cov.verify_fail, 0);
    atomic_init(&cov.merge_busy_fallback, 0);

    if (pthread_create(&cov_tid, NULL, cov_thread, &cov) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov pthread_create");
        return -1;
    }

    if (with_merger) {
        marg.rel = &rel;
        marg.cov = &cov;
        marg.interval_us = merger_interval_us;
        if (pthread_create(&merger_tid, NULL, merger_thread, &marg) != 0) {
            atomic_store_explicit(&cov.stop, 1, memory_order_release);
            pthread_join(cov_tid, NULL);
            delete_relation(&rel);
            txn_test_fail(name, "merger pthread_create");
            return -1;
        }
    }

    for (i = 0; i < n_writers; i++) {
        wargs[i].rel = &rel;
        wargs[i].params = &params;
        wargs[i].txn_start = (uint64_t)i * txns_per_writer;
        wargs[i].txn_count = txns_per_writer;
        wargs[i].seed = 1000u + i * 17u;
        if (pthread_create(&writer_tids[i], NULL, writer_thread, &wargs[i]) !=
            0) {
            atomic_store_explicit(&cov.stop, 1, memory_order_release);
            while (i > 0)
                pthread_join(writer_tids[--i], NULL);
            pthread_join(cov_tid, NULL);
            if (with_merger)
                pthread_join(merger_tid, NULL);
            delete_relation(&rel);
            txn_test_fail(name, "writer pthread_create");
            return -1;
        }
    }

    for (i = 0; i < n_writers; i++)
        pthread_join(writer_tids[i], NULL);

    atomic_store_explicit(&cov.stop, 1, memory_order_release);
    pthread_join(cov_tid, NULL);
    if (with_merger)
        pthread_join(merger_tid, NULL);

    fails = atomic_load_explicit(&cov.verify_fail, memory_order_relaxed);
    oks = atomic_load_explicit(&cov.verify_ok, memory_order_relaxed);
    printf("  [%s] cov_ok=%llu cov_fail=%llu merge_busy=%llu\n", name,
           (unsigned long long)oks, (unsigned long long)fails,
           (unsigned long long)atomic_load_explicit(&cov.merge_busy_fallback,
                                                    memory_order_relaxed));

    if (fails > 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov mismatch");
        return -1;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return -1;
    }

    delete_relation(&rel);
    txn_test_pass(name);
    return 0;
}

/* ---- black-box: txn_read snapshot isolation under concurrent writers ---- */

static void
test_concurrent_long_snapshot(void)
{
    const char *name = "concurrent_long_snapshot";
    relation_t rel;
    dataset_params_t params;
    pthread_t holder_tid;
    pthread_t writer_tids[4];
    writer_arg_t wargs[4];
    snapshot_holder_arg_t harg;
    uint32_t i;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    memset(&harg, 0, sizeof(harg));
    harg.rel = &rel;
    harg.hold_us = 500000;
    atomic_init(&harg.stop, 0);
    atomic_init(&harg.snapshot_drift, 0);

    if (pthread_create(&holder_tid, NULL, snapshot_holder_thread, &harg) !=
        0) {
        delete_relation(&rel);
        txn_test_fail(name, "holder pthread_create");
        return;
    }

    for (i = 0; i < 4; i++) {
        wargs[i].rel = &rel;
        wargs[i].params = &params;
        wargs[i].txn_start = (uint64_t)i * 800;
        wargs[i].txn_count = 800;
        wargs[i].seed = 2000u + i;
        if (pthread_create(&writer_tids[i], NULL, writer_thread, &wargs[i]) !=
            0) {
            atomic_store_explicit(&harg.stop, 1, memory_order_release);
            pthread_join(holder_tid, NULL);
            while (i > 0)
                pthread_join(writer_tids[--i], NULL);
            delete_relation(&rel);
            txn_test_fail(name, "writer pthread_create");
            return;
        }
    }

    for (i = 0; i < 4; i++)
        pthread_join(writer_tids[i], NULL);

    atomic_store_explicit(&harg.stop, 1, memory_order_release);
    pthread_join(holder_tid, NULL);

    if (atomic_load_explicit(&harg.snapshot_drift, memory_order_relaxed)) {
        delete_relation(&rel);
        txn_test_fail(name, "snapshot drift");
        return;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return;
    }

    delete_relation(&rel);
    txn_test_pass(name);
}

/* ---- gray-box: COV OLTP + oracle workloads ---- */

static void
test_concurrent_cov_oltp(void)
{
    txn_test_tests_run++;
    (void)run_cov_oltp("concurrent_cov_oltp", 4, 1250, 0, 0);
}

static void
test_concurrent_cov_oltp_merge(void)
{
    txn_test_tests_run++;
    (void)run_cov_oltp("concurrent_cov_oltp_merge", 4, 2000, 1, 50000);
}

static void
test_concurrent_long_snapshot_col_oracle(void)
{
    const char *name = "concurrent_long_snapshot_col_oracle";
    relation_t rel;
    dataset_params_t params;
    cov_ctx_t cov;
    pthread_t cov_tid;
    pthread_t holder_tid;
    pthread_t writer_tids[4];
    writer_arg_t wargs[4];
    snapshot_col_oracle_arg_t harg;
    uint32_t i;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    memset(&cov, 0, sizeof(cov));
    cov.rel = &rel;
    atomic_init(&cov.stop, 0);
    atomic_init(&cov.verify_ok, 0);
    atomic_init(&cov.verify_fail, 0);
    atomic_init(&cov.merge_busy_fallback, 0);

    memset(&harg, 0, sizeof(harg));
    harg.rel = &rel;
    harg.cov = &cov;
    harg.hold_us = 500000;
    atomic_init(&harg.snapshot_drift, 0);
    atomic_init(&harg.oracle_fail, 0);

    if (pthread_create(&cov_tid, NULL, cov_thread, &cov) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov pthread_create");
        return;
    }
    if (pthread_create(&holder_tid, NULL, snapshot_col_oracle_holder_thread,
                       &harg) != 0) {
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        delete_relation(&rel);
        txn_test_fail(name, "holder pthread_create");
        return;
    }

    for (i = 0; i < 4; i++) {
        wargs[i].rel = &rel;
        wargs[i].params = &params;
        wargs[i].txn_start = (uint64_t)i * 800;
        wargs[i].txn_count = 800;
        wargs[i].seed = 3000u + i;
        if (pthread_create(&writer_tids[i], NULL, writer_thread, &wargs[i]) !=
            0) {
            atomic_store_explicit(&cov.stop, 1, memory_order_release);
            pthread_join(holder_tid, NULL);
            pthread_join(cov_tid, NULL);
            while (i > 0)
                pthread_join(writer_tids[--i], NULL);
            delete_relation(&rel);
            txn_test_fail(name, "writer pthread_create");
            return;
        }
    }

    for (i = 0; i < 4; i++)
        pthread_join(writer_tids[i], NULL);

    atomic_store_explicit(&cov.stop, 1, memory_order_release);
    pthread_join(holder_tid, NULL);
    pthread_join(cov_tid, NULL);

    if (atomic_load_explicit(&harg.snapshot_drift, memory_order_relaxed)) {
        delete_relation(&rel);
        txn_test_fail(name, "snapshot drift");
        return;
    }
    if (atomic_load_explicit(&harg.oracle_fail, memory_order_relaxed)) {
        delete_relation(&rel);
        txn_test_fail(name, "col oracle drift");
        return;
    }
    if (atomic_load_explicit(&cov.verify_fail, memory_order_relaxed) > 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov fail");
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
test_multithread_paths(uint32_t nthreads)
{
    char name[64];
    relation_t rel;
    dataset_params_t params;
    txn_workload_stats_t st;

    snprintf(name, sizeof(name), "multithread_%u_paths", nthreads);
    txn_test_tests_run++;

    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_run_workload(&rel, &params, 5000, nthreads, 1234u, &st,
                              NULL) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "workload");
        return;
    }
    printf("  [%s] committed=%llu aborted=%llu live_rows=%llu\n", name,
           (unsigned long long)st.committed_txns,
           (unsigned long long)st.aborted_txns,
           (unsigned long long)rel.num_tuples);

    if (st.committed_txns == 0) {
        delete_relation(&rel);
        txn_test_fail(name, "no commits");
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
test_multithread_conflicts(void)
{
    const char *name = "multithread_conflicts";
    relation_t rel;
    dataset_params_t params;
    txn_workload_params_t wp;
    txn_workload_stats_t st;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    txn_test_fill_workload(&wp, &params, 4000, 555u);
    wp.mix_insert = 0.1;
    wp.mix_update = 0.8;
    wp.mix_delete = 0.1;
    wp.zipf_skew = 1.3;
    wp.txn_ops_min = 2;
    wp.txn_ops_max = 6;

    if (run_txn_workload(&rel, &wp, 8, &st) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "workload");
        return;
    }
    printf("  [%s] committed=%llu aborted=%llu\n", name,
           (unsigned long long)st.committed_txns,
           (unsigned long long)st.aborted_txns);

    if (st.aborted_txns == 0) {
        fprintf(stderr,
                "  note: 0 aborts (still OK if no WW conflicts this seed)\n");
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

static void
test_stress_mt_multi_op(void)
{
    const char *name = "stress_mt_multi_op";
    enum { NTHREADS = 8 };
    relation_t rel;
    dataset_params_t params;
    txn_test_mt_multi_op_ctx_t ctx;
    txn_test_mt_multi_op_thread_arg_t targs[NTHREADS];
    pthread_t threads[NTHREADS];
    uint64_t committed;
    uint64_t aborted;
    uint64_t ops_done;
    uint32_t i;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    memset(&ctx, 0, sizeof(ctx));
    ctx.rel = &rel;
    ctx.params = params;
    ctx.txn_per_thread = 3000;
    ctx.ops_min = 4;
    ctx.ops_max = 10;
    atomic_init(&ctx.committed, 0);
    atomic_init(&ctx.aborted, 0);
    atomic_init(&ctx.ops_done, 0);

    for (i = 0; i < NTHREADS; i++) {
        targs[i].shared = &ctx;
        targs[i].thread_id = i;
        targs[i].seed = 0xC0FFEEu ^ (i * 2654435761u);
        if (pthread_create(&threads[i], NULL,
                           txn_test_stress_mt_multi_op_thread, &targs[i]) != 0) {
            while (i > 0)
                pthread_join(threads[--i], NULL);
            delete_relation(&rel);
            txn_test_fail(name, "pthread_create");
            return;
        }
    }
    for (i = 0; i < NTHREADS; i++)
        pthread_join(threads[i], NULL);

    committed = atomic_load_explicit(&ctx.committed, memory_order_relaxed);
    aborted = atomic_load_explicit(&ctx.aborted, memory_order_relaxed);
    ops_done = atomic_load_explicit(&ctx.ops_done, memory_order_relaxed);

    printf("  [%s] threads=%u txn/thread=%llu total_txn=%llu\n", name, NTHREADS,
           (unsigned long long)ctx.txn_per_thread,
           (unsigned long long)ctx.txn_per_thread * NTHREADS);
    printf("  [%s] ops/txn=[%u,%u] committed=%llu aborted=%llu ops_ok=%llu\n",
           name, ctx.ops_min, ctx.ops_max, (unsigned long long)committed,
           (unsigned long long)aborted, (unsigned long long)ops_done);
    printf("  [%s] live_rows=%llu\n", name,
           (unsigned long long)rel.num_tuples);

    if (committed == 0) {
        delete_relation(&rel);
        txn_test_fail(name, "no committed txns");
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
test_stress_8thread_20k_txn(void)
{
    const char *name = "stress_8thread_20k_txn";
    relation_t rel;
    dataset_params_t params;
    txn_workload_stats_t st;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }
    if (txn_test_run_workload(&rel, &params, 20000, 8, 777u, &st, NULL) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "workload");
        return;
    }
    printf("  [%s] committed=%llu aborted=%llu live_rows=%llu\n", name,
           (unsigned long long)st.committed_txns,
           (unsigned long long)st.aborted_txns,
           (unsigned long long)rel.num_tuples);

    if (!txn_test_check_col_workflow(&rel, name)) {
        delete_relation(&rel);
        return;
    }
    delete_relation(&rel);
    txn_test_pass(name);
}

/* ---- white-box: merge-busy deterministic races ---- */

static void
test_concurrent_merge_busy_deterministic(void)
{
    const char *name = "concurrent_merge_busy_deterministic";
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
    cov_ctx_t cov;
    pthread_t cov_tid;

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

    memset(&cov, 0, sizeof(cov));
    cov.rel = &rel;
    atomic_init(&cov.stop, 0);
    atomic_init(&cov.verify_ok, 0);
    atomic_init(&cov.verify_fail, 0);
    atomic_init(&cov.merge_busy_fallback, 0);
    if (pthread_create(&cov_tid, NULL, cov_thread, &cov) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov pthread_create");
        return;
    }

    if (setenv("HTAP_MERGE_PAUSE", "1", 1) != 0) {
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        delete_relation(&rel);
        txn_test_fail(name, "setenv");
        return;
    }

    memset(&mctx, 0, sizeof(mctx));
    mctx.rel = &rel;
    if (pthread_create(&tid, NULL, txn_test_merge_busy_thread, &mctx) != 0) {
        unsetenv("HTAP_MERGE_PAUSE");
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        delete_relation(&rel);
        txn_test_fail(name, "merge pthread_create");
        return;
    }
    usleep(200000);

    read_ts = relation_latest_committed_ts(&rel);
    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    col = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*col));
    if (!ref || !col) {
        pthread_join(tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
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
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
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
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "fallback oracle");
        return;
    }

    pthread_join(tid, NULL);
    unsetenv("HTAP_MERGE_PAUSE");

    if (mctx.rc != COL_OK) {
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "merge finish");
        return;
    }

    atomic_store_explicit(&cov.stop, 1, memory_order_release);
    pthread_join(cov_tid, NULL);

    if (atomic_load_explicit(&cov.verify_fail, memory_order_relaxed) > 0) {
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "cov after merge");
        return;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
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
test_concurrent_merge_busy_barrier(void)
{
    const char *name = "concurrent_merge_busy_barrier";
    relation_t rel;
    dataset_params_t params;
    pthread_barrier_t barrier;
    pthread_t writer_tid;
    pthread_t merger_tid;
    merge_busy_barrier_writer_arg_t warg;
    merge_busy_barrier_merger_arg_t marg;
    txn_test_merge_busy_ctx_t mctx;
    group_result_t *ref;
    group_result_t *col;
    uint64_t read_ts;
    int64_t base;
    int rv;
    unsigned spin;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    if (txn_test_read_visible_amount(&rel, 10, &base) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "baseline read");
        return;
    }
    if (txn_test_commit_update_amount(&rel, 10, base + 100) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "seed delta");
        return;
    }

    read_ts = relation_latest_committed_ts(&rel);

    if (pthread_barrier_init(&barrier, NULL, 3) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "barrier init");
        return;
    }

    if (setenv("HTAP_MERGE_PAUSE", "1", 1) != 0) {
        pthread_barrier_destroy(&barrier);
        delete_relation(&rel);
        txn_test_fail(name, "setenv");
        return;
    }

    warg.rel = &rel;
    warg.barrier = &barrier;
    warg.new_amount = base + 200;

    memset(&mctx, 0, sizeof(mctx));
    mctx.rel = &rel;
    marg.rel = &rel;
    marg.barrier = &barrier;
    marg.mctx = &mctx;

    if (pthread_create(&writer_tid, NULL, merge_busy_barrier_writer_thread,
                       &warg) != 0) {
        unsetenv("HTAP_MERGE_PAUSE");
        pthread_barrier_destroy(&barrier);
        delete_relation(&rel);
        txn_test_fail(name, "writer pthread_create");
        return;
    }
    if (pthread_create(&merger_tid, NULL, merge_busy_barrier_merger_thread,
                       &marg) != 0) {
        pthread_join(writer_tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        pthread_barrier_destroy(&barrier);
        delete_relation(&rel);
        txn_test_fail(name, "merger pthread_create");
        return;
    }

    pthread_barrier_wait(&barrier);

    for (spin = 0; spin < 1000000u && !col_merge_busy(&rel); spin++)
        sched_yield();

    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    col = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*col));
    if (!ref || !col) {
        pthread_join(writer_tid, NULL);
        pthread_join(merger_tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        pthread_barrier_destroy(&barrier);
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "calloc");
        return;
    }

    rv = col_aggregate_visible(&rel, col);
    if (rv != COL_BUSY_ROW_FALLBACK && rv != COL_OK) {
        pthread_join(writer_tid, NULL);
        pthread_join(merger_tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        pthread_barrier_destroy(&barrier);
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "expected busy fallback");
        return;
    }

    if (txn_test_row_aggregate_latest(&rel, ref) != 0 ||
        txn_test_col_aggregate_maybe_row(&rel, read_ts, col) != 0 ||
        !txn_test_results_equal(ref, col, rel.num_groups)) {
        pthread_join(writer_tid, NULL);
        pthread_join(merger_tid, NULL);
        unsetenv("HTAP_MERGE_PAUSE");
        pthread_barrier_destroy(&barrier);
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "fallback oracle");
        return;
    }

    pthread_join(writer_tid, NULL);
    pthread_join(merger_tid, NULL);
    unsetenv("HTAP_MERGE_PAUSE");
    pthread_barrier_destroy(&barrier);

    if (mctx.rc != COL_OK) {
        free(ref);
        free(col);
        delete_relation(&rel);
        txn_test_fail(name, "merge finish");
        return;
    }
    if (!txn_test_check_col_workflow(&rel, name)) {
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
test_concurrent_col_stale_read_fence(void)
{
    const char *name = "concurrent_col_stale_read_fence";
    relation_t rel;
    dataset_params_t params;
    cov_ctx_t cov;
    snapshot_col_oracle_arg_t harg;
    merger_arg_t marg;
    pthread_t cov_tid;
    pthread_t holder_tid;
    pthread_t writer_tids[4];
    pthread_t merger_tid;
    writer_arg_t wargs[4];
    uint32_t i;

    txn_test_tests_run++;
    if (txn_test_setup_col_base(&rel, &params) != 0) {
        txn_test_fail(name, "setup");
        return;
    }

    if (txn_test_commit_single_update(&rel, 10) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "seed delta");
        return;
    }

    memset(&cov, 0, sizeof(cov));
    cov.rel = &rel;
    atomic_init(&cov.stop, 0);
    atomic_init(&cov.verify_ok, 0);
    atomic_init(&cov.verify_fail, 0);
    atomic_init(&cov.merge_busy_fallback, 0);

    memset(&harg, 0, sizeof(harg));
    harg.rel = &rel;
    harg.cov = &cov;
    harg.hold_us = 800000;
    atomic_init(&harg.snapshot_drift, 0);
    atomic_init(&harg.oracle_fail, 0);

    marg.rel = &rel;
    marg.cov = &cov;
    marg.interval_us = 50000;

    if (pthread_create(&cov_tid, NULL, cov_thread, &cov) != 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov pthread_create");
        return;
    }
    if (pthread_create(&holder_tid, NULL, snapshot_col_oracle_holder_thread,
                       &harg) != 0) {
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(cov_tid, NULL);
        delete_relation(&rel);
        txn_test_fail(name, "holder pthread_create");
        return;
    }
    if (pthread_create(&merger_tid, NULL, merger_thread, &marg) != 0) {
        atomic_store_explicit(&cov.stop, 1, memory_order_release);
        pthread_join(holder_tid, NULL);
        pthread_join(cov_tid, NULL);
        delete_relation(&rel);
        txn_test_fail(name, "merger pthread_create");
        return;
    }

    for (i = 0; i < 4; i++) {
        wargs[i].rel = &rel;
        wargs[i].params = &params;
        wargs[i].txn_start = (uint64_t)i * 400;
        wargs[i].txn_count = 400;
        wargs[i].seed = 4000u + i;
        if (pthread_create(&writer_tids[i], NULL, writer_thread, &wargs[i]) !=
            0) {
            atomic_store_explicit(&cov.stop, 1, memory_order_release);
            while (i > 0)
                pthread_join(writer_tids[--i], NULL);
            pthread_join(merger_tid, NULL);
            pthread_join(holder_tid, NULL);
            pthread_join(cov_tid, NULL);
            delete_relation(&rel);
            txn_test_fail(name, "writer pthread_create");
            return;
        }
    }

    for (i = 0; i < 4; i++)
        pthread_join(writer_tids[i], NULL);

    atomic_store_explicit(&cov.stop, 1, memory_order_release);
    pthread_join(merger_tid, NULL);
    pthread_join(holder_tid, NULL);
    pthread_join(cov_tid, NULL);

    if (atomic_load_explicit(&harg.snapshot_drift, memory_order_relaxed)) {
        delete_relation(&rel);
        txn_test_fail(name, "snapshot drift");
        return;
    }
    if (atomic_load_explicit(&harg.oracle_fail, memory_order_relaxed)) {
        delete_relation(&rel);
        txn_test_fail(name, "col oracle mismatch");
        return;
    }
    if (atomic_load_explicit(&cov.verify_fail, memory_order_relaxed) > 0) {
        delete_relation(&rel);
        txn_test_fail(name, "cov mismatch");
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
main(int argc, char **argv)
{
    int stale_only = 0;
    int stress_only = 0;

    if (argc > 1 && strcmp(argv[1], "stale_read_fence") == 0)
        stale_only = 1;
    else if (argc > 1 && strcmp(argv[1], "stress_mt_multi_op") == 0)
        stress_only = 1;

    printf("=== txn_concurrent_test%s ===\n\n",
           stale_only ? " (stale_read_fence only)"
                      : (stress_only ? " (stress_mt_multi_op only)" : ""));

    if (stale_only) {
        test_concurrent_col_stale_read_fence();
        printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
               txn_test_tests_failed);
        return txn_test_tests_failed ? 1 : 0;
    }

    if (stress_only) {
        test_stress_mt_multi_op();
        printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
               txn_test_tests_failed);
        return txn_test_tests_failed ? 1 : 0;
    }

    /* 黑盒：并发 writer 下 holder txn_read 不变 */
    printf("--- black-box ---\n");
    test_concurrent_long_snapshot();

    /* 灰盒：持续/终态 col ≡ row oracle，多线程 workload */
    printf("\n--- gray-box ---\n");
    test_concurrent_cov_oltp();
    test_concurrent_cov_oltp_merge();
    test_concurrent_long_snapshot_col_oracle();
    test_multithread_paths(2);
    test_multithread_paths(4);
    test_multithread_paths(8);
    test_multithread_conflicts();
    test_stress_mt_multi_op();
    test_stress_8thread_20k_txn();

    /* 白盒：HTAP_MERGE_PAUSE + pthread_barrier 下 merge_busy 语义 */
    printf("\n--- white-box ---\n");
    test_concurrent_merge_busy_deterministic();
    test_concurrent_merge_busy_barrier();
    test_concurrent_col_stale_read_fence();

    printf("\n=== %d tests, %d failed ===\n", txn_test_tests_run,
           txn_test_tests_failed);
    return txn_test_tests_failed ? 1 : 0;
}

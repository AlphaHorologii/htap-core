/**
 * @file txn_perf.c
 * @brief Txn throughput: insert / update / delete workloads run separately.
 */
#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "generator.h"
#include "txn.h"

#ifndef BENCH_SMOKE
#define PERF_TUPLES       1000000ull
#else
#define PERF_TUPLES       100000ull
#endif

#define PERF_GROUPS       10000ull
#define PERF_NTHREADS     4u
#define PERF_INSERT_TXNS  PERF_TUPLES
#define PERF_UPDATE_TXNS  (PERF_TUPLES * 20ull)
#define PERF_DELETE_TXNS  PERF_TUPLES

typedef struct {
    const char *label;
    double mix_insert;
    double mix_update;
    double mix_delete;
    uint64_t txn_count;
    double zipf_skew;
} txn_perf_case_t;

static int
setup_relation(relation_t *rel, dataset_params_t *params, uint64_t tuples,
               uint64_t groups, uint64_t map_max, double zipf_skew,
               uint32_t nthreads)
{
    memset(rel, 0, sizeof(*rel));
    memset(params, 0, sizeof(*params));
    params->num_tuples = tuples;
    params->num_groups = groups;
    params->map_max = map_max;
    params->zipf_skew = zipf_skew;
    params->seed = 42u;
    params->nthreads = nthreads;
    params->amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    params->quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    if (validate_params(params) != 0)
        return -1;
    if (create_dataset(rel, params) != 0)
        return -1;
    if (relation_init_txn(rel, params) != 0) {
        delete_relation(rel);
        return -1;
    }
    return 0;
}

static int
run_case(const txn_perf_case_t *tc, uint64_t tuples, uint64_t groups,
         uint32_t nthreads)
{
    relation_t rel;
    dataset_params_t params;
    txn_workload_params_t wp;
    txn_workload_stats_t st;
    bench_timer_t timer;
    double sec;
    double qps;

    uint64_t map_max;

    map_max = tuples;
    if (tc->mix_insert > 0.0)
        map_max = tuples + tc->txn_count;

    if (setup_relation(&rel, &params, tuples, groups, map_max, tc->zipf_skew,
                       nthreads) != 0) {
        fprintf(stderr, "FAIL [%s]: setup\n", tc->label);
        return -1;
    }

    memset(&wp, 0, sizeof(wp));
    wp.txn_count = tc->txn_count;
    if (tc->mix_delete > 0.0 && tc->mix_insert == 0.0 && tc->mix_update == 0.0 &&
        wp.txn_count > rel.num_tuples)
        wp.txn_count = rel.num_tuples;
    wp.mix_insert = tc->mix_insert;
    wp.mix_update = tc->mix_update;
    wp.mix_delete = tc->mix_delete;
    wp.txn_ops_min = 1;
    wp.txn_ops_max = 1;
    wp.zipf_skew = tc->zipf_skew;
    wp.seed = 99u;
    wp.row_gen = params;

    bench_start(&timer);
    if (run_txn_workload(&rel, &wp, nthreads, &st) != 0) {
        fprintf(stderr, "FAIL [%s]: run_txn_workload\n", tc->label);
        delete_relation(&rel);
        return -1;
    }
    sec = bench_elapsed_sec(&timer);
    delete_relation(&rel);

    if (sec <= 0.0) {
        fprintf(stderr, "FAIL [%s]: non-positive elapsed time\n", tc->label);
        return -1;
    }
    if (st.committed_ops == 0) {
        fprintf(stderr, "FAIL [%s]: no committed ops\n", tc->label);
        return -1;
    }

    qps = (double)st.committed_ops / sec;
    printf("%-8s | %4u thr | %10llu txns | %10llu ops | %8llu abort | "
           "%9.3f s | %14.0f op/s\n",
           tc->label, (unsigned)nthreads,
           (unsigned long long)st.committed_txns,
           (unsigned long long)st.committed_ops,
           (unsigned long long)st.aborted_txns, sec, qps);
    if (st.aborted_txns > 0) {
        printf("         abort breakdown: not_found=%llu no_mem=%llu err=%llu "
               "commit=%llu\n",
               (unsigned long long)st.abort_not_found,
               (unsigned long long)st.abort_no_mem,
               (unsigned long long)st.abort_err,
               (unsigned long long)st.abort_commit);
    }
    return 0;
}

int
main(void)
{
    static const txn_perf_case_t cases[] = {
        {"insert", 1.0, 0.0, 0.0, PERF_INSERT_TXNS, 0.0},
        {"update", 0.0, 1.0, 0.0, PERF_UPDATE_TXNS, 1.5},
        {"delete", 0.0, 0.0, 1.0, PERF_DELETE_TXNS, 0.0},
    };
    size_t i;
    int failed = 0;

    printf("=== bench/txn_perf ===\n");
    printf("dataset: tuples=%llu groups=%llu threads=%u (1 op/txn)\n",
           (unsigned long long)PERF_TUPLES, (unsigned long long)PERF_GROUPS,
           (unsigned)PERF_NTHREADS);
    printf("workload: insert=%llu update=%llu delete=%llu txns\n\n",
           (unsigned long long)PERF_INSERT_TXNS,
           (unsigned long long)PERF_UPDATE_TXNS,
           (unsigned long long)PERF_DELETE_TXNS);
    printf("%-8s | thr  |  committed |       ops |   abort |   elapsed |            op/s\n");
    printf("---------+------+------------+-----------+---------+-----------+----------------\n");

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (run_case(&cases[i], PERF_TUPLES, PERF_GROUPS, PERF_NTHREADS) != 0)
            failed++;
    }

    printf("\n");
    if (failed) {
        fprintf(stderr, "FAIL: %zu case(s) failed\n", failed);
        return 1;
    }
    printf("PASS: %zu txn perf case(s)\n", sizeof(cases) / sizeof(cases[0]));
    return 0;
}

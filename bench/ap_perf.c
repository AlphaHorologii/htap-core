/**
 * @file ap_perf.c
 * @brief Pure AP throughput: col_aggregate_visible with varying client count.
 */
#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "htap_bench.h"

#ifndef BENCH_SMOKE
#define PERF_TUPLES     1000000ull
#define PERF_WARMUP_SEC 10u
#define PERF_DURATION   60u
#else
#define PERF_TUPLES     100000ull
#define PERF_WARMUP_SEC 3u
#define PERF_DURATION   10u
#endif

#define PERF_GROUPS     10000ull
#define PERF_FILL_THR   8u

typedef struct {
    const char *label;
    uint32_t n_ap;
} ap_perf_case_t;

static int
run_case(const ap_perf_case_t *tc, relation_t *rel,
         const htap_bench_config_t *base)
{
    htap_bench_config_t cfg = *base;
    htap_bench_stats_t st;
    double col_pct;

    cfg.n_tp = 0;
    cfg.n_ap = tc->n_ap;

    if (htap_bench_run(rel, &cfg, &st) != 0) {
        fprintf(stderr, "FAIL [%s]: htap_bench_run\n", tc->label);
        return -1;
    }
    if (st.ap_queries == 0) {
        fprintf(stderr, "FAIL [%s]: no AP queries\n", tc->label);
        return -1;
    }

    col_pct = st.ap_queries > 0
                  ? 100.0 * (double)(st.ap_queries - st.ap_row_fallback) /
                        (double)st.ap_queries
                  : 0.0;

    printf("%-8s | %4u ap | %10llu q | %10llu fallback | %8llu busy | "
           "%9.3f s | %14.0f qps | col %.1f%%\n",
           tc->label, (unsigned)tc->n_ap,
           (unsigned long long)st.ap_queries,
           (unsigned long long)st.ap_row_fallback,
           (unsigned long long)st.ap_merge_busy, st.elapsed_sec, st.ap_qps,
           col_pct);
    return 0;
}

int
main(void)
{
    static const ap_perf_case_t cases[] = {
        {"ap_x1", 1u},
        {"ap_x4", 4u},
        {"ap_x8", 8u},
    };
    htap_bench_config_t cfg;
    dataset_params_t dp;
    relation_t rel;
    size_t i;
    int failed = 0;

    htap_bench_default_config(&cfg);
    cfg.num_tuples = PERF_TUPLES;
    cfg.num_groups = PERF_GROUPS;
    cfg.warmup_sec = PERF_WARMUP_SEC;
    cfg.duration_sec = PERF_DURATION;
    cfg.fill_nthreads = PERF_FILL_THR;
    cfg.n_tp = 0;
    cfg.n_ap = 1;

    printf("=== bench/ap_perf ===\n");
    printf("dataset: tuples=%llu groups=%llu fill_threads=%u\n",
           (unsigned long long)PERF_TUPLES, (unsigned long long)PERF_GROUPS,
           (unsigned)PERF_FILL_THR);
    printf("window: warmup=%us duration=%us (pure AP, col_aggregate_visible)\n\n",
           cfg.warmup_sec, cfg.duration_sec);
    printf("%-8s |  ap |   queries |    fallback |     busy |   elapsed |            qps | path\n");
    printf("---------+-----+-----------+-------------+----------+-----------+----------------+------\n");

    memset(&rel, 0, sizeof(rel));
    if (htap_bench_setup(&rel, &dp, &cfg) != 0) {
        fprintf(stderr, "FAIL: setup\n");
        return 1;
    }

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        if (run_case(&cases[i], &rel, &cfg) != 0)
            failed++;
    }

    delete_relation(&rel);

    printf("\n");
    if (failed) {
        fprintf(stderr, "FAIL: %zu case(s) failed\n", failed);
        return 1;
    }
    printf("PASS: %zu ap perf case(s)\n", sizeof(cases) / sizeof(cases[0]));
    return 0;
}

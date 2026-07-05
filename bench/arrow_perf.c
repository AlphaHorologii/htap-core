/**
 * @file arrow_perf.c
 * @brief Static bulk-load: row reference_aggregate vs Arrow column scan.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "generator.h"
#include "htap_arrow.h"

#ifndef BENCH_SMOKE
#define PERF_TUPLES  1000000ull
#define PERF_ITERS   3u
#else
#define PERF_TUPLES  100000ull
#define PERF_ITERS   1u
#endif

#define PERF_GROUPS  10000ull
#define PERF_THREADS 4u

int
main(void)
{
    dataset_params_t params;
    relation_t rel;
    arrow_table_t *arrow = NULL;
    group_result_t *ref;
    group_result_t *arow;
    bench_timer_t timer;
    double ms_build = 0.0;
    double ms_agg = 0.0;
    uint64_t cs_ref = 0;
    uint64_t cs_arrow = 0;
    unsigned i;

    memset(&params, 0, sizeof(params));
    memset(&rel, 0, sizeof(rel));
    params.num_tuples = PERF_TUPLES;
    params.num_groups = PERF_GROUPS;
    params.zipf_skew = 1.5;
    params.seed = 42u;
    params.nthreads = PERF_THREADS;
    params.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    params.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    if (validate_params(&params) != 0 ||
        create_dataset(&rel, &params) != 0) {
        fprintf(stderr, "FAIL: dataset setup\n");
        return 1;
    }

    ref = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*ref));
    arow = (group_result_t *)calloc((size_t)rel.num_groups, sizeof(*arow));
    if (!ref || !arow) {
        fprintf(stderr, "FAIL: calloc results\n");
        free(ref);
        free(arow);
        delete_relation(&rel);
        return 1;
    }

    bench_start(&timer);
    if (arrow_from_relation(&rel, &arrow) != 0) {
        fprintf(stderr, "FAIL: arrow_from_relation\n");
        goto fail;
    }
    ms_build = bench_elapsed_ms(&timer);

    if (reference_aggregate(&rel, ref) != 0) {
        fprintf(stderr, "FAIL: reference_aggregate\n");
        goto fail;
    }
    if (checksum_from_results(ref, rel.num_groups, &cs_ref) != 0) {
        fprintf(stderr, "FAIL: checksum ref\n");
        goto fail;
    }

    for (i = 0; i < PERF_ITERS; i++) {
        memset(arow, 0, (size_t)rel.num_groups * sizeof(*arow));
        bench_start(&timer);
        if (arrow_aggregate(arrow, arow) != 0) {
            fprintf(stderr, "FAIL: arrow_aggregate\n");
            goto fail;
        }
        ms_agg += bench_elapsed_ms(&timer);
    }
    ms_agg /= (double)PERF_ITERS;

    if (checksum_from_results(arow, rel.num_groups, &cs_arrow) != 0 ||
        cs_ref != cs_arrow) {
        fprintf(stderr, "FAIL: arrow vs reference checksum mismatch "
                        "ref=0x%llx arrow=0x%llx\n",
                (unsigned long long)cs_ref, (unsigned long long)cs_arrow);
        goto fail;
    }

    printf("=== bench/arrow_perf ===\n");
    printf("tuples=%llu groups=%llu iters=%u\n",
           (unsigned long long)PERF_TUPLES, (unsigned long long)PERF_GROUPS,
           PERF_ITERS);
    printf("build_arrow     %10.3f ms\n", ms_build);
    printf("arrow_aggregate %10.3f ms  (%.2f M rows/s)\n", ms_agg,
           ms_agg > 0.0 ? (double)PERF_TUPLES / ms_agg / 1000.0 : 0.0);
    printf("checksum OK 0x%016llx\n", (unsigned long long)cs_ref);

    arrow_free(arrow);
    free(ref);
    free(arow);
    delete_relation(&rel);
    return 0;

fail:
    arrow_free(arrow);
    free(ref);
    free(arow);
    delete_relation(&rel);
    return 1;
}

#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <string.h>
#include <time.h>

#include "agg_types.h"
#include "agg_generator.h"
#include "agg_arrow.h"
#include "agg_hash.h"

_Static_assert(sizeof(agg_row_t) == HTAP_AGG_ROW_BYTES, "agg_row_t row bytes");
_Static_assert(offsetof(agg_row_t, group_key) == 0, "group_key offset");
_Static_assert(offsetof(agg_row_t, amount) == 8, "amount offset");
_Static_assert(sizeof(agg_row_t) == HTAP_AGG_KEY_MEASURE_BYTES +
                                      HTAP_AGG_PAYLOAD_BYTES,
               "row = key/measures + payload");

typedef struct {
    struct timespec start;
} bench_timer_t;

static void
bench_start(bench_timer_t *t)
{
    clock_gettime(CLOCK_MONOTONIC, &t->start);
}

static double
bench_elapsed_ms(const bench_timer_t *t)
{
    struct timespec end;

    clock_gettime(CLOCK_MONOTONIC, &end);
    return (double)(end.tv_sec - t->start.tv_sec) * 1000.0 +
           (double)(end.tv_nsec - t->start.tv_nsec) / 1e6;
}

static double
bench_median_ms(double *samples, unsigned n)
{
    unsigned i;
    unsigned j;

    for (i = 1; i < n; i++) {
        double v = samples[i];
        j = i;
        while (j > 0 && samples[j - 1] > v) {
            samples[j] = samples[j - 1];
            j--;
        }
        samples[j] = v;
    }
    if (n % 2)
        return samples[n / 2];
    return 0.5 * (samples[n / 2 - 1] + samples[n / 2]);
}

static void
bench_print_line(const char *label, double ms, uint64_t num_tuples,
                 unsigned iters)
{
    double sec = ms / 1000.0;
    double tps = (sec > 0.0) ? (double)num_tuples / sec : 0.0;

    if (iters > 1)
        printf("  %-16s %10.3f ms  %10.2f M tuples/s  (%u runs, best)\n",
               label, ms, tps / 1e6, iters);
    else
        printf("  %-16s %10.3f ms  %10.2f M tuples/s\n", label, ms,
               tps / 1e6);
}

static unsigned
run_timed_agg_row(const agg_relation_t *rel, agg_group_result_t *results,
                  unsigned iters, double *best_ms, double *median_ms)
{
    unsigned i;
    double *samples = NULL;
    bench_timer_t timer;
    double min_ms = 1e300;

    if (iters > 1) {
        samples = (double *)malloc((size_t)iters * sizeof(double));
        if (!samples)
            return 0;
    }

    for (i = 0; i < iters; i++) {
        memset(results, 0, (size_t)rel->num_groups * sizeof(*results));
        bench_start(&timer);
        if (agg_hash_aggregate(rel, results) != 0) {
            free(samples);
            return 0;
        }
        {
            double ms = bench_elapsed_ms(&timer);
            if (samples)
                samples[i] = ms;
            if (ms < min_ms)
                min_ms = ms;
        }
    }

    *best_ms = min_ms;
    if (samples) {
        *median_ms = bench_median_ms(samples, iters);
        free(samples);
    } else {
        *median_ms = min_ms;
    }
    return 1;
}

static unsigned
run_timed_agg_arrow(const agg_arrow_table_t *arrow,
                    agg_group_result_t *results, uint64_t num_groups,
                    unsigned iters, double *best_ms, double *median_ms)
{
    unsigned i;
    double *samples = NULL;
    bench_timer_t timer;
    double min_ms = 1e300;

    if (iters > 1) {
        samples = (double *)malloc((size_t)iters * sizeof(double));
        if (!samples)
            return 0;
    }

    for (i = 0; i < iters; i++) {
        memset(results, 0, (size_t)num_groups * sizeof(*results));
        bench_start(&timer);
        if (agg_arrow_hash_aggregate(arrow, results) != 0) {
            free(samples);
            return 0;
        }
        {
            double ms = bench_elapsed_ms(&timer);
            if (samples)
                samples[i] = ms;
            if (ms < min_ms)
                min_ms = ms;
        }
    }

    *best_ms = min_ms;
    if (samples) {
        *median_ms = bench_median_ms(samples, iters);
        free(samples);
    } else {
        *median_ms = min_ms;
    }
    return 1;
}

static void
usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s <num_tuples> <num_groups> [zipf_skew] [seed] "
            "[nthreads] [bench_iters]\n"
            "\n"
            "  bench_iters  repeat hash GROUP BY and report best time "
            "(default 1)\n",
            prog);
}

static void
print_group_sample(const char *label, const agg_group_result_t *results,
                   uint64_t num_groups)
{
    uint64_t sample_g = 0;
    unsigned i;

    for (i = 0; i < num_groups; i++) {
        if (results[i].count > 0) {
            sample_g = i;
            break;
        }
    }

    printf("%s group %llu: count=%llu sum_amount=%lld sum_quantity=%lld "
           "avg_score=%.6f\n",
           label, (unsigned long long)(sample_g + 1),
           (unsigned long long)results[sample_g].count,
           (long long)results[sample_g].sum_amount,
           (long long)results[sample_g].sum_quantity,
           results[sample_g].avg_score);

    if (results[sample_g].count > 0) {
        double recon =
            results[sample_g].avg_score * (double)results[sample_g].count;
        printf("%s   avg_check: avg*count=%.6f sum_score=%.6f\n", label,
               recon, results[sample_g].sum_score);
    }
}

static int
results_equal(const agg_group_result_t *a, const agg_group_result_t *b,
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
main(int argc, char **argv)
{
    agg_relation_t rel;
    agg_dataset_params_t params;
    agg_group_result_t *row_results;
    agg_group_result_t *arrow_results;
    agg_group_result_t *direct_results;
    agg_arrow_table_t *arrow = NULL;
    uint64_t row_checksum = 0;
    uint64_t arrow_checksum = 0;
    unsigned bench_iters = 1;
    bench_timer_t timer;
    double ms_generate = 0.0;
    double ms_agg_row = 0.0;
    double ms_agg_row_median = 0.0;
    double ms_build_arrow = 0.0;
    double ms_agg_arrow = 0.0;
    double ms_agg_arrow_median = 0.0;

    if (argc < 3) {
        usage(argv[0]);
        return 1;
    }

    params.num_tuples = (uint64_t)strtoull(argv[1], NULL, 10);
    params.num_groups = (uint64_t)strtoull(argv[2], NULL, 10);
    params.zipf_skew = (argc > 3) ? strtod(argv[3], NULL) : 0.0;
    params.seed = (argc > 4) ? (unsigned)strtoul(argv[4], NULL, 10) : 42u;
    params.nthreads = (argc > 5) ? (uint32_t)strtoul(argv[5], NULL, 10) : 4u;
    if (argc > 6)
        bench_iters = (unsigned)strtoul(argv[6], NULL, 10);
    if (bench_iters < 1)
        bench_iters = 1;
    params.amount_mod = HTAP_AGG_DEFAULT_AMOUNT_MOD;
    params.quantity_mod = HTAP_AGG_DEFAULT_QUANTITY_MOD;

    if (agg_validate_params(&params) != 0) {
        fprintf(stderr, "invalid parameters\n");
        return 1;
    }

    printf("column layout (row store, %u B rows):\n", HTAP_AGG_ROW_BYTES);
    printf("  agg cols   %u B (group_key + amount + quantity + score)\n",
           HTAP_AGG_KEY_MEASURE_BYTES);
    printf("  payload    %u B (filled, not used by GROUP BY)\n",
           HTAP_AGG_PAYLOAD_BYTES);
    printf("  row total  %zu B\n\n", sizeof(agg_row_t));

    bench_start(&timer);
    if (agg_create_dataset(&rel, &params) != 0) {
        fprintf(stderr, "agg_create_dataset failed\n");
        return 1;
    }
    ms_generate = bench_elapsed_ms(&timer);

    printf("[row] generated %llu tuples, %llu groups, %u threads\n",
           (unsigned long long)rel.num_tuples,
           (unsigned long long)rel.num_groups, params.nthreads);
    printf("[row] sample row[0]: key=%d amount=%lld quantity=%lld score=%.6f\n",
           rel.rows[0].group_key, (long long)rel.rows[0].amount,
           (long long)rel.rows[0].quantity, rel.rows[0].score);

    row_results = (agg_group_result_t *)calloc(
        (size_t)rel.num_groups, sizeof(agg_group_result_t));
    if (!row_results) {
        agg_delete_relation(&rel);
        return 1;
    }

    if (!run_timed_agg_row(&rel, row_results, bench_iters, &ms_agg_row,
                           &ms_agg_row_median)) {
        fprintf(stderr, "agg_hash_aggregate (row) failed\n");
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }

    print_group_sample("[row]", row_results, rel.num_groups);

    if (agg_checksum_from_results(row_results, rel.num_groups, &row_checksum) !=
        0) {
        fprintf(stderr, "agg_checksum_from_results (row) failed\n");
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }

    direct_results = (agg_group_result_t *)calloc(
        (size_t)rel.num_groups, sizeof(agg_group_result_t));
    if (!direct_results) {
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }
    if (agg_reference_aggregate(&rel, direct_results) == 0 &&
        results_equal(row_results, direct_results, rel.num_groups))
        printf("[row] hash GROUP BY matches direct-index reference.\n");
    else
        printf("[row] WARNING: hash GROUP BY differs from direct-index.\n");

    printf("[row] checksum=0x%016llx\n\n", (unsigned long long)row_checksum);
    free(direct_results);

    bench_start(&timer);
    if (agg_arrow_from_relation(&rel, &arrow) != 0) {
        fprintf(stderr, "agg_arrow_from_relation failed\n");
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }
    ms_build_arrow = bench_elapsed_ms(&timer);

    printf("[arrow] RecordBatch rows=%llu columns=4 (group_key, amount, "
           "quantity, score)\n",
           (unsigned long long)agg_arrow_num_rows(arrow));

    arrow_results = (agg_group_result_t *)calloc(
        (size_t)rel.num_groups, sizeof(agg_group_result_t));
    if (!arrow_results) {
        agg_arrow_free(arrow);
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }

    if (!run_timed_agg_arrow(arrow, arrow_results, rel.num_groups, bench_iters,
                             &ms_agg_arrow, &ms_agg_arrow_median)) {
        fprintf(stderr, "agg_arrow_hash_aggregate failed\n");
        agg_arrow_free(arrow);
        free(arrow_results);
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }

    print_group_sample("[arrow]", arrow_results, rel.num_groups);

    if (agg_checksum_from_results(arrow_results, rel.num_groups,
                                  &arrow_checksum) != 0) {
        fprintf(stderr, "agg_checksum_from_results (arrow) failed\n");
        agg_arrow_free(arrow);
        free(arrow_results);
        free(row_results);
        agg_delete_relation(&rel);
        return 1;
    }

    printf("[arrow] checksum=0x%016llx\n", (unsigned long long)arrow_checksum);

    if (row_checksum == arrow_checksum &&
        results_equal(row_results, arrow_results, rel.num_groups))
        printf("\nOK: row hash GROUP BY and Arrow hash GROUP BY match.\n");
    else
        printf("\nMISMATCH: row vs Arrow results differ.\n");

    {
        double row_data_mib =
            (double)(rel.num_tuples * sizeof(agg_row_t)) / (1024.0 * 1024.0);
        double row_scan_mib =
            (double)(rel.num_tuples * HTAP_AGG_KEY_MEASURE_BYTES) /
            (1024.0 * 1024.0);
        double arrow_col_mib =
            (double)(rel.num_tuples * (sizeof(int32_t) + 2 * sizeof(int64_t) +
                                       sizeof(double))) /
            (1024.0 * 1024.0);

        printf("\n--- timing (CLOCK_MONOTONIC, open-addressing hash GROUP BY)"
               " ---\n");
        bench_print_line("generate", ms_generate, rel.num_tuples, 1);
        bench_print_line("groupby_row", ms_agg_row, rel.num_tuples, bench_iters);
        if (bench_iters > 1)
            printf("  %-16s %10.3f ms  (median of %u runs)\n", "groupby_row",
                   ms_agg_row_median, bench_iters);
        bench_print_line("build_arrow", ms_build_arrow, rel.num_tuples, 1);
        bench_print_line("groupby_arrow", ms_agg_arrow, rel.num_tuples,
                         bench_iters);
        if (bench_iters > 1)
            printf("  %-16s %10.3f ms  (median of %u runs)\n", "groupby_arrow",
                   ms_agg_arrow_median, bench_iters);
        printf("  %-16s %10.3f ms  (build_arrow + groupby_arrow)\n",
               "arrow_total",
               ms_build_arrow + ms_agg_arrow);
        printf("  row store %.2f MiB (%u B/row) | agg cols only ~%.2f MiB\n",
               row_data_mib, HTAP_AGG_ROW_BYTES, row_scan_mib);
        printf("  arrow columns ~%.2f MiB (payload not materialized)\n",
               arrow_col_mib);
    }

    agg_arrow_free(arrow);
    free(arrow_results);
    free(row_results);
    agg_delete_relation(&rel);
    return (row_checksum == arrow_checksum) ? 0 : 1;
}

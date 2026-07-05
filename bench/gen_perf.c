/**
 * @file gen_perf.c
 * @brief Measure dataset generator latency across scales.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "generator.h"

static int
run_case(uint64_t tuples, uint64_t groups, uint32_t nthreads, double *elapsed_out,
         uint64_t *checksum_out, uint64_t *bytes_out)
{
    dataset_params_t p;
    relation_t rel;
    bench_timer_t timer;
    uint64_t checksum = 0;

    memset(&p, 0, sizeof(p));
    memset(&rel, 0, sizeof(rel));
    p.num_tuples = tuples;
    p.num_groups = groups;
    p.zipf_skew = 1.5;
    p.seed = 42u;
    p.nthreads = nthreads;
    p.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    p.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    bench_start(&timer);
    if (create_dataset(&rel, &p) != 0)
        return -1;

    if (compute_checksum(&rel, &checksum) != 0) {
        delete_relation(&rel);
        return -1;
    }
    if (bytes_out)
        *bytes_out = rel.map_bytes;
    delete_relation(&rel);

    if (elapsed_out)
        *elapsed_out = bench_elapsed_sec(&timer);
    if (checksum_out)
        *checksum_out = checksum;
    return 0;
}

int
main(void)
{
    static const uint64_t scales[] = {1000000ull, 5000000ull, 10000000ull,
                                      20000000ull};
    const uint64_t groups = 10000ull;
    const uint32_t nthreads = 8u;
    size_t i;

    printf("=== bench/gen_perf ===\n");
    printf("groups=%llu nthreads=%u zipf=1.5 seed=42\n\n",
           (unsigned long long)groups, (unsigned)nthreads);
    printf("%12s | %10s | %12s | %12s | %10s | %18s\n", "tuples", "seconds",
           "rows/sec", "mmap_bytes", "MiB", "checksum");
    printf("-------------+------------+--------------+--------------+------------+--------------------\n");

    for (i = 0; i < sizeof(scales) / sizeof(scales[0]); i++) {
        double sec = 0.0;
        double rps;
        uint64_t cs = 0;
        uint64_t bytes = 0;
        uint64_t n = scales[i];

        if (run_case(n, groups, nthreads, &sec, &cs, &bytes) != 0) {
            fprintf(stderr, "FAIL: generation failed at tuples=%llu\n",
                    (unsigned long long)n);
            return 1;
        }
        if (sec <= 0.0) {
            fprintf(stderr, "FAIL: non-positive elapsed time at tuples=%llu\n",
                    (unsigned long long)n);
            return 1;
        }
        rps = (double)n / sec;
        printf("%12llu | %10.4f | %12.0f | %12llu | %10.2f | 0x%016llx\n",
               (unsigned long long)n, sec, rps, (unsigned long long)bytes,
               (double)bytes / (1024.0 * 1024.0), (unsigned long long)cs);
    }

    printf("\nPASS: measured %zu scales\n",
           sizeof(scales) / sizeof(scales[0]));
    return 0;
}

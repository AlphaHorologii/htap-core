/**
 * @file init_perf.c
 * @brief Cold-start row/column store construction cost by phase.
 */
#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "generator.h"
#include "txn.h"

static uint64_t
parse_u64(const char *s)
{
    char *end = NULL;
    unsigned long long v;
    size_t len;

    if (!s || !*s)
        return 0;
    len = strlen(s);
    if (len > 1 && (s[len - 1] == 'M' || s[len - 1] == 'm')) {
        char buf[64];
        if (len >= sizeof(buf))
            return 0;
        memcpy(buf, s, len - 1);
        buf[len - 1] = '\0';
        v = strtoull(buf, &end, 10);
        if (!end || *end != '\0')
            return 0;
        return (uint64_t)v * 1000000ull;
    }
    v = strtoull(s, &end, 10);
    if (!end || *end != '\0')
        return 0;
    return (uint64_t)v;
}

static void
usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --smoke           100K + 1M scales\n"
            "  --tuples N|M      run single scale only (default: 1M..20M)\n"
            "  --groups N        default 10000\n"
            "  --threads N       fill threads (default 8)\n",
            prog);
}

static double
col_store_mib(uint64_t num_tuples)
{
    double bytes = (double)num_tuples *
                   (double)(sizeof(int32_t) + 2 * sizeof(int64_t) +
                            sizeof(double));
    return bytes / (1024.0 * 1024.0);
}

static int
run_scale(uint64_t tuples, uint64_t groups, uint32_t nthreads,
          double *row_mmap_ms, double *row_fill_ms, double *txn_attach_ms,
          double *col_seed_ms, uint64_t *checksum_out)
{
    dataset_params_t p;
    relation_t rel;
    bench_timer_t timer;
    double attach_sec = 0.0;
    double seed_sec = 0.0;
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
    if (dataset_prepare_mmap(&rel, &p) != 0)
        return -1;
    *row_mmap_ms = bench_elapsed_ms(&timer);

    bench_start(&timer);
    if (dataset_fill_rows(&rel, &p) != 0) {
        delete_relation(&rel);
        return -1;
    }
    *row_fill_ms = bench_elapsed_ms(&timer);

    bench_start(&timer);
    if (relation_init_txn_phased(&rel, &p, &attach_sec, &seed_sec) != 0) {
        delete_relation(&rel);
        return -1;
    }
    (void)bench_elapsed_ms(&timer);
    *txn_attach_ms = attach_sec * 1000.0;
    *col_seed_ms = seed_sec * 1000.0;

    if (compute_checksum(&rel, &checksum) != 0) {
        delete_relation(&rel);
        return -1;
    }
    delete_relation(&rel);
    *checksum_out = checksum;
    return 0;
}

int
main(int argc, char **argv)
{
    static const uint64_t default_scales[] = {1000000ull, 5000000ull,
                                            10000000ull, 20000000ull};
    const uint64_t *scales = default_scales;
    size_t nscales = sizeof(default_scales) / sizeof(default_scales[0]);
    const uint64_t groups_default = 10000ull;
    uint64_t groups = groups_default;
    const uint32_t nthreads_default = 8u;
    uint32_t nthreads = nthreads_default;
    int smoke = 0;
    int single = 0;
    uint64_t single_tuples = 0;
    size_t i;

    for (i = 1; i < (size_t)argc; i++) {
        if (strcmp(argv[i], "--smoke") == 0)
            smoke = 1;
        else if (strcmp(argv[i], "--tuples") == 0 && i + 1 < (size_t)argc) {
            single_tuples = parse_u64(argv[++i]);
            single = 1;
        } else if (strcmp(argv[i], "--groups") == 0 && i + 1 < (size_t)argc)
            groups = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--threads") == 0 && i + 1 < (size_t)argc)
            nthreads = (uint32_t)strtoul(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            usage(argv[0]);
            return 0;
        } else {
            fprintf(stderr, "unknown arg: %s\n", argv[i]);
            usage(argv[0]);
            return 1;
        }
    }

    if (single) {
        static uint64_t one_scale;

        one_scale = single_tuples;
        scales = &one_scale;
        nscales = 1;
    } else if (smoke) {
        static const uint64_t smoke_scales[] = {100000ull, 1000000ull};
        scales = smoke_scales;
        nscales = sizeof(smoke_scales) / sizeof(smoke_scales[0]);
    }

    if (single && single_tuples == 0) {
        fprintf(stderr, "invalid --tuples value\n");
        return 1;
    }

    printf("=== bench/init_perf ===\n");
    printf("groups=%llu nthreads=%u zipf=1.5 seed=42%s\n\n",
           (unsigned long long)groups, (unsigned)nthreads,
           smoke ? " (smoke)" : (single ? " (single)" : ""));
    printf("%12s | %10s | %10s | %11s | %10s | %10s | %8s | %8s | %18s\n",
           "tuples", "mmap_ms", "fill_ms", "txn_att_ms", "col_seed",
           "total_ms", "row_GiB", "col_MiB", "checksum");
    printf("-------------+------------+------------+-------------+------------+------------+----------+----------+--------------------\n");

    for (i = 0; i < nscales; i++) {
        double mmap_ms = 0.0;
        double fill_ms = 0.0;
        double attach_ms = 0.0;
        double seed_ms = 0.0;
        uint64_t cs = 0;
        uint64_t n = scales[i];
        double total_ms;
        double row_gib;

        if (run_scale(n, groups, nthreads, &mmap_ms, &fill_ms, &attach_ms,
                      &seed_ms, &cs) != 0) {
            fprintf(stderr, "FAIL at tuples=%llu\n", (unsigned long long)n);
            return 1;
        }
        total_ms = mmap_ms + fill_ms + attach_ms + seed_ms;
        row_gib = (double)(n * 2ull) * (double)sizeof(row_t) / (1024.0 * 1024.0 * 1024.0);

        printf("%12llu | %10.3f | %10.3f | %11.3f | %10.3f | %10.3f | %8.2f | %8.2f | 0x%016llx\n",
               (unsigned long long)n, mmap_ms, fill_ms, attach_ms, seed_ms,
               total_ms, row_gib, col_store_mib(n),
               (unsigned long long)cs);
    }

    printf("\nPASS: %zu scale(s)\n", nscales);
    return 0;
}

/**
 * @file frontier.c
 * @brief HATrick-style throughput frontier (TP vs AP) for htap-core.
 */
#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bench_timer.h"
#include "htap_bench.h"

typedef enum frontier_mode_t {
    FRONTIER_MODE_DEFAULT = 0,
    FRONTIER_MODE_PEAK_TP = 1,
    FRONTIER_MODE_PEAK_AP = 2,
    FRONTIER_MODE_GRID = 3,
    FRONTIER_MODE_SATURATION = 4,
    FRONTIER_MODE_POINT = 5
} frontier_mode_t;

typedef struct limits_manifest_t {
    uint64_t num_tuples;
    uint64_t num_groups;
    uint64_t map_max;
    unsigned warmup_sec;
    unsigned duration_sec;
    uint64_t measure_tp_ops;
    uint64_t measure_ap_queries;
    unsigned measure_timeout_sec;
    unsigned seed;
    uint32_t max_tp;
    uint32_t max_ap;
    double peak_tp_throughput;
    double peak_ap_throughput;
    int has_max_tp;
    int has_max_ap;
    int has_peak_tp_throughput;
    int has_peak_ap_throughput;
} limits_manifest_t;

static const double k_ratios[] = {0.0, 0.1, 0.2, 0.5, 0.8, 1.0};
static const size_t k_nratios = sizeof(k_ratios) / sizeof(k_ratios[0]);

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

static uint32_t
clients_from_ratio(double ratio, uint32_t peak)
{
    uint32_t c;

    if (ratio <= 0.0 || peak == 0)
        return 0;
    c = (uint32_t)((double)peak * ratio);
    if (c == 0)
        c = 1;
    return c;
}

static void
usage(const char *prog)
{
    fprintf(stderr,
            "Usage: %s [options]\n"
            "  --tuples N|M     default 1000000 (smoke) / 20000000\n"
            "  --groups N       default 10000\n"
            "  --warmup SEC     default 30 (smoke) / 30\n"
            "  --duration SEC   time-based measure (legacy; both measure-* 0)\n"
            "  --measure-tp-ops N   stop after N committed TP ops (default 2M)\n"
            "  --measure-ap-queries N  pure AP stop target (default 20K; mixed ignores)\n"
            "  --measure-timeout SEC   count-mode wall cap (default 600)\n"
            "  --smoke          1M tuples, 3x3 manual grid, skip saturation\n"
            "  --saturation     find max_tp/max_ap then 6x6 ratio grid\n"
            "  --peak-tp-only   find TP peak only, write limits\n"
            "  --peak-ap-only   find AP peak only, merge limits\n"
            "  --grid-only      read limits, run ratio grid only\n"
            "  --point-only     run one grid point (--n-tp/--n-ap required)\n"
            "  --n-tp N         TP clients (with --point-only)\n"
            "  --n-ap N         AP clients (with --point-only)\n"
            "  --limits-out PATH  write/update limits manifest JSON\n"
            "  --limits-in PATH   read limits manifest JSON\n"
            "  --probe-csv PATH   peak probe detail CSV\n"
            "  --max-tp N       override max_tp (grid / debug)\n"
            "  --max-ap N       override max_ap (grid / debug)\n"
            "  --csv PATH       write grid results CSV\n"
            "  --seed N         default 42\n"
            "  --map-max N|M    mmap row slot limit (0 => num_tuples)\n",
            prog);
}

static void
limits_from_config(limits_manifest_t *lim, const htap_bench_config_t *cfg)
{
    memset(lim, 0, sizeof(*lim));
    lim->num_tuples = cfg->num_tuples;
    lim->num_groups = cfg->num_groups;
    lim->map_max = cfg->map_max ? cfg->map_max : htap_bench_effective_map_max(cfg);
    lim->warmup_sec = cfg->warmup_sec;
    lim->duration_sec = cfg->duration_sec;
    lim->measure_tp_ops = cfg->measure_tp_ops;
    lim->measure_ap_queries = cfg->measure_ap_queries;
    lim->measure_timeout_sec = cfg->measure_timeout_sec;
    lim->seed = cfg->seed;
}

static int
json_extract_u64(const char *json, const char *key, uint64_t *out)
{
    char pattern[64];
    unsigned long long v;

    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    json = strstr(json, pattern);
    if (!json)
        return -1;
    json += strlen(pattern);
    while (*json == ' ' || *json == '\t')
        json++;
    v = strtoull(json, NULL, 10);
    *out = (uint64_t)v;
    return 0;
}

static int
json_extract_u32(const char *json, const char *key, uint32_t *out)
{
    uint64_t v;

    if (json_extract_u64(json, key, &v) != 0)
        return -1;
    *out = (uint32_t)v;
    return 0;
}

static int
json_extract_double(const char *json, const char *key, double *out)
{
    char pattern[64];
    char *end;

    snprintf(pattern, sizeof(pattern), "\"%s\":", key);
    json = strstr(json, pattern);
    if (!json)
        return -1;
    json += strlen(pattern);
    while (*json == ' ' || *json == '\t')
        json++;
    *out = strtod(json, &end);
    return (end == json) ? -1 : 0;
}

static int
read_limits_file(const char *path, limits_manifest_t *lim)
{
    FILE *fp;
    char *buf;
    long sz;
    size_t nread;

    if (!path || !lim)
        return -1;

    fp = fopen(path, "r");
    if (!fp)
        return -1;

    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return -1;
    }
    sz = ftell(fp);
    if (sz < 0) {
        fclose(fp);
        return -1;
    }
    if (fseek(fp, 0, SEEK_SET) != 0) {
        fclose(fp);
        return -1;
    }

    buf = (char *)malloc((size_t)sz + 1);
    if (!buf) {
        fclose(fp);
        return -1;
    }
    nread = fread(buf, 1, (size_t)sz, fp);
    fclose(fp);
    buf[nread] = '\0';

    memset(lim, 0, sizeof(*lim));
    if (json_extract_u64(buf, "num_tuples", &lim->num_tuples) != 0)
        goto fail;
    if (json_extract_u64(buf, "num_groups", &lim->num_groups) != 0)
        goto fail;
    if (json_extract_u64(buf, "map_max", &lim->map_max) != 0)
        goto fail;
    if (json_extract_u32(buf, "warmup_sec", &lim->warmup_sec) != 0)
        goto fail;
    if (json_extract_u32(buf, "duration_sec", &lim->duration_sec) != 0)
        goto fail;
    if (json_extract_u64(buf, "measure_tp_ops", &lim->measure_tp_ops) != 0)
        lim->measure_tp_ops = 0;
    if (json_extract_u64(buf, "measure_ap_queries", &lim->measure_ap_queries) != 0)
        lim->measure_ap_queries = 0;
    if (json_extract_u32(buf, "measure_timeout_sec", &lim->measure_timeout_sec) != 0)
        lim->measure_timeout_sec = 0;

    if (json_extract_u32(buf, "seed", &lim->seed) != 0)
        goto fail;

    if (json_extract_u32(buf, "max_tp", &lim->max_tp) == 0)
        lim->has_max_tp = 1;
    if (json_extract_u32(buf, "max_ap", &lim->max_ap) == 0)
        lim->has_max_ap = 1;
    if (json_extract_double(buf, "peak_tp_throughput",
                            &lim->peak_tp_throughput) == 0)
        lim->has_peak_tp_throughput = 1;
    if (json_extract_double(buf, "peak_ap_throughput",
                            &lim->peak_ap_throughput) == 0)
        lim->has_peak_ap_throughput = 1;

    free(buf);
    return 0;

fail:
    free(buf);
    return -1;
}

static int
write_limits_file(const char *path, const limits_manifest_t *lim)
{
    FILE *fp;

    if (!path || !lim)
        return -1;

    fp = fopen(path, "w");
    if (!fp)
        return -1;

    if (fprintf(fp,
                "{\n"
                "  \"num_tuples\": %llu,\n"
                "  \"num_groups\": %llu,\n"
                "  \"map_max\": %llu,\n"
                "  \"warmup_sec\": %u,\n"
                "  \"duration_sec\": %u,\n"
                "  \"measure_tp_ops\": %llu,\n"
                "  \"measure_ap_queries\": %llu,\n"
                "  \"measure_timeout_sec\": %u,\n"
                "  \"seed\": %u,\n"
                "  \"max_tp\": %u,\n"
                "  \"max_ap\": %u,\n"
                "  \"peak_tp_throughput\": %.6f,\n"
                "  \"peak_ap_throughput\": %.6f\n"
                "}\n",
                (unsigned long long)lim->num_tuples,
                (unsigned long long)lim->num_groups,
                (unsigned long long)lim->map_max, lim->warmup_sec,
                lim->duration_sec,
                (unsigned long long)lim->measure_tp_ops,
                (unsigned long long)lim->measure_ap_queries,
                lim->measure_timeout_sec, lim->seed, (unsigned)lim->max_tp,
                (unsigned)lim->max_ap, lim->peak_tp_throughput,
                lim->peak_ap_throughput) < 0) {
        fclose(fp);
        return -1;
    }

    if (fclose(fp) != 0)
        return -1;
    return 0;
}

static int
limits_config_matches(const limits_manifest_t *lim,
                      const htap_bench_config_t *cfg)
{
    uint64_t map_max = cfg->map_max ? cfg->map_max : htap_bench_effective_map_max(cfg);

    if (lim->num_tuples != cfg->num_tuples ||
        lim->num_groups != cfg->num_groups || lim->map_max != map_max ||
        lim->warmup_sec != cfg->warmup_sec ||
        lim->duration_sec != cfg->duration_sec ||
        lim->measure_tp_ops != cfg->measure_tp_ops ||
        lim->measure_ap_queries != cfg->measure_ap_queries ||
        lim->measure_timeout_sec != cfg->measure_timeout_sec ||
        lim->seed != cfg->seed) {
        fprintf(stderr,
                "limits config mismatch:\n"
                "  limits: tuples=%llu groups=%llu map_max=%llu "
                "warmup=%u duration=%u tp_ops=%llu ap_q=%llu timeout=%u seed=%u\n"
                "  cli:    tuples=%llu groups=%llu map_max=%llu "
                "warmup=%u duration=%u tp_ops=%llu ap_q=%llu timeout=%u seed=%u\n",
                (unsigned long long)lim->num_tuples,
                (unsigned long long)lim->num_groups,
                (unsigned long long)lim->map_max, lim->warmup_sec,
                lim->duration_sec,
                (unsigned long long)lim->measure_tp_ops,
                (unsigned long long)lim->measure_ap_queries,
                lim->measure_timeout_sec, lim->seed,
                (unsigned long long)cfg->num_tuples,
                (unsigned long long)cfg->num_groups,
                (unsigned long long)map_max, cfg->warmup_sec,
                cfg->duration_sec,
                (unsigned long long)cfg->measure_tp_ops,
                (unsigned long long)cfg->measure_ap_queries,
                cfg->measure_timeout_sec, cfg->seed);
        return 0;
    }
    return 1;
}

static int
write_probe_csv_header(FILE *fp)
{
    return fprintf(fp, "phase,clients,tp_op_per_sec,ap_qps,elapsed_sec\n") < 0;
}

static int
rebuild_dataset(relation_t *rel, dataset_params_t *dp,
                const htap_bench_config_t *cfg, double *setup_sec_out)
{
    bench_timer_t timer;

    bench_start(&timer);
    if (htap_bench_rebuild(rel, dp, cfg) != 0)
        return -1;
    if (setup_sec_out)
        *setup_sec_out = bench_elapsed_sec(&timer);
    return 0;
}

static int
run_point(relation_t *rel, const htap_bench_config_t *base, uint32_t n_tp,
          uint32_t n_ap, htap_bench_stats_t *st)
{
    htap_bench_config_t cfg = *base;

    cfg.n_tp = n_tp;
    cfg.n_ap = n_ap;
    return htap_bench_run(rel, &cfg, st);
}

static void
print_point(uint32_t n_tp, uint32_t n_ap, const htap_bench_stats_t *st)
{
    printf("tp_clients=%u ap_clients=%u tp_op/s=%.2f ap_qps=%.2f "
           "abort=%llu row_fallback=%llu merge_busy=%llu\n",
           (unsigned)n_tp, (unsigned)n_ap, st->tp_op_per_sec, st->ap_qps,
           (unsigned long long)st->tp_aborted_txns,
           (unsigned long long)st->ap_row_fallback,
           (unsigned long long)st->ap_merge_busy);
}

static int
write_csv_header(FILE *fp)
{
    return fprintf(fp,
                   "n_tp,n_ap,tp_op_per_sec,ap_qps,tp_committed_ops,"
                   "ap_queries,ap_row_fallback,tp_aborted,ap_merge_busy,"
                   "elapsed_sec\n") < 0;
}

static int
write_csv_row(FILE *fp, uint32_t n_tp, uint32_t n_ap,
              const htap_bench_stats_t *st)
{
    int rv;

    rv = fprintf(fp, "%u,%u,%.6f,%.6f,%llu,%llu,%llu,%llu,%llu,%.6f\n",
                 (unsigned)n_tp, (unsigned)n_ap, st->tp_op_per_sec, st->ap_qps,
                 (unsigned long long)st->tp_committed_ops,
                 (unsigned long long)st->ap_queries,
                 (unsigned long long)st->ap_row_fallback,
                 (unsigned long long)st->tp_aborted_txns,
                 (unsigned long long)st->ap_merge_busy, st->elapsed_sec) < 0;
    if (rv == 0)
        fflush(fp);
    return rv;
}

static int
run_grid(relation_t *rel, dataset_params_t *dp, const htap_bench_config_t *cfg,
         int smoke, uint32_t max_tp, uint32_t max_ap, FILE *csv)
{
    size_t i;
    size_t j;

    if (smoke) {
        static const double smoke_r[] = {0.0, 0.5, 1.0};
        for (i = 0; i < 3; i++) {
            for (j = 0; j < 3; j++) {
                htap_bench_stats_t st;
                uint32_t n_tp = clients_from_ratio(smoke_r[i], max_tp);
                uint32_t n_ap = clients_from_ratio(smoke_r[j], max_ap);
                double setup_sec = 0.0;

                if (rebuild_dataset(rel, dp, cfg, &setup_sec) != 0) {
                    fprintf(stderr, "setup failed tp=%u ap=%u\n",
                            (unsigned)n_tp, (unsigned)n_ap);
                    return -1;
                }
                printf("setup=%.2fs ", setup_sec);
                fflush(stdout);

                if (run_point(rel, cfg, n_tp, n_ap, &st) != 0) {
                    fprintf(stderr, "FAIL tp=%u ap=%u\n", (unsigned)n_tp,
                            (unsigned)n_ap);
                    return -1;
                }
                print_point(n_tp, n_ap, &st);
                if (csv && write_csv_row(csv, n_tp, n_ap, &st) != 0) {
                    fprintf(stderr, "csv write failed\n");
                    return -1;
                }
            }
        }
        return 0;
    }

    for (i = 0; i < k_nratios; i++) {
        for (j = 0; j < k_nratios; j++) {
            htap_bench_stats_t st;
            uint32_t n_tp = clients_from_ratio(k_ratios[i], max_tp);
            uint32_t n_ap = clients_from_ratio(k_ratios[j], max_ap);
            double setup_sec = 0.0;

            if (rebuild_dataset(rel, dp, cfg, &setup_sec) != 0) {
                fprintf(stderr, "setup failed tp=%u ap=%u\n", (unsigned)n_tp,
                        (unsigned)n_ap);
                return -1;
            }
            printf("setup=%.2fs ", setup_sec);
            fflush(stdout);

            if (run_point(rel, cfg, n_tp, n_ap, &st) != 0) {
                fprintf(stderr, "FAIL tp=%u ap=%u\n", (unsigned)n_tp,
                        (unsigned)n_ap);
                return -1;
            }
            print_point(n_tp, n_ap, &st);
            if (csv && write_csv_row(csv, n_tp, n_ap, &st) != 0) {
                fprintf(stderr, "csv write failed\n");
                return -1;
            }
        }
    }
    return 0;
}

int
main(int argc, char **argv)
{
    htap_bench_config_t cfg;
    dataset_params_t dp;
    relation_t rel;
    limits_manifest_t lim;
    limits_manifest_t existing;
    FILE *csv = NULL;
    FILE *probe_csv = NULL;
    int smoke = 0;
    frontier_mode_t mode = FRONTIER_MODE_DEFAULT;
    const char *csv_path = NULL;
    const char *limits_out = NULL;
    const char *limits_in = NULL;
    const char *probe_csv_path = NULL;
    uint32_t max_tp = 8;
    uint32_t max_ap = 4;
    uint32_t max_tp_cli = 0;
    uint32_t max_ap_cli = 0;
    uint32_t point_n_tp = 0;
    uint32_t point_n_ap = 0;
    int point_n_tp_set = 0;
    int point_n_ap_set = 0;
    int max_tp_override = 0;
    int max_ap_override = 0;
    size_t i;

    htap_bench_default_config(&cfg);
    cfg.num_tuples = 20000000ull;
    cfg.warmup_sec = 0u;
    cfg.duration_sec = 0u;
    cfg.measure_tp_ops = 2000000ull;
    cfg.measure_ap_queries = 20000ull;
    cfg.measure_timeout_sec = 600u;

    for (i = 1; i < (size_t)argc; i++) {
        if (strcmp(argv[i], "--smoke") == 0)
            smoke = 1;
        else if (strcmp(argv[i], "--saturation") == 0)
            mode = FRONTIER_MODE_SATURATION;
        else if (strcmp(argv[i], "--peak-tp-only") == 0)
            mode = FRONTIER_MODE_PEAK_TP;
        else if (strcmp(argv[i], "--peak-ap-only") == 0)
            mode = FRONTIER_MODE_PEAK_AP;
        else if (strcmp(argv[i], "--grid-only") == 0)
            mode = FRONTIER_MODE_GRID;
        else if (strcmp(argv[i], "--point-only") == 0)
            mode = FRONTIER_MODE_POINT;
        else if (strcmp(argv[i], "--n-tp") == 0 && i + 1 < (size_t)argc) {
            point_n_tp = (uint32_t)strtoul(argv[++i], NULL, 10);
            point_n_tp_set = 1;
        } else if (strcmp(argv[i], "--n-ap") == 0 && i + 1 < (size_t)argc) {
            point_n_ap = (uint32_t)strtoul(argv[++i], NULL, 10);
            point_n_ap_set = 1;
        } else if (strcmp(argv[i], "--tuples") == 0 && i + 1 < (size_t)argc)
            cfg.num_tuples = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--groups") == 0 && i + 1 < (size_t)argc)
            cfg.num_groups = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--warmup") == 0 && i + 1 < (size_t)argc)
            cfg.warmup_sec = (unsigned)strtoul(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--duration") == 0 && i + 1 < (size_t)argc)
            cfg.duration_sec = (unsigned)strtoul(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--measure-tp-ops") == 0 &&
                 i + 1 < (size_t)argc)
            cfg.measure_tp_ops = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--measure-ap-queries") == 0 &&
                 i + 1 < (size_t)argc)
            cfg.measure_ap_queries = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--measure-timeout") == 0 &&
                 i + 1 < (size_t)argc)
            cfg.measure_timeout_sec = (unsigned)strtoul(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--csv") == 0 && i + 1 < (size_t)argc)
            csv_path = argv[++i];
        else if (strcmp(argv[i], "--limits-out") == 0 && i + 1 < (size_t)argc)
            limits_out = argv[++i];
        else if (strcmp(argv[i], "--limits-in") == 0 && i + 1 < (size_t)argc)
            limits_in = argv[++i];
        else if (strcmp(argv[i], "--probe-csv") == 0 && i + 1 < (size_t)argc)
            probe_csv_path = argv[++i];
        else if (strcmp(argv[i], "--max-tp") == 0 && i + 1 < (size_t)argc) {
            max_tp_cli = (uint32_t)strtoul(argv[++i], NULL, 10);
            max_tp_override = 1;
        } else if (strcmp(argv[i], "--max-ap") == 0 && i + 1 < (size_t)argc) {
            max_ap_cli = (uint32_t)strtoul(argv[++i], NULL, 10);
            max_ap_override = 1;
        } else if (strcmp(argv[i], "--seed") == 0 && i + 1 < (size_t)argc)
            cfg.seed = (unsigned)strtoul(argv[++i], NULL, 10);
        else if (strcmp(argv[i], "--map-max") == 0 && i + 1 < (size_t)argc)
            cfg.map_max = parse_u64(argv[++i]);
        else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            usage(argv[0]);
            return 0;
        } else {
            fprintf(stderr, "unknown arg: %s\n", argv[i]);
            usage(argv[0]);
            return 1;
        }
    }

    if (smoke) {
        cfg.num_tuples = 1000000ull;
        cfg.warmup_sec = 5u;
        cfg.duration_sec = 0u;
        cfg.measure_tp_ops = 50000ull;
        cfg.measure_ap_queries = 10ull;
        cfg.measure_timeout_sec = 120u;
        max_tp = 4;
        max_ap = 2;
    }

    if (mode == FRONTIER_MODE_PEAK_TP && !limits_out) {
        fprintf(stderr, "--peak-tp-only requires --limits-out\n");
        return 1;
    }
    if (mode == FRONTIER_MODE_PEAK_AP && !limits_out) {
        fprintf(stderr, "--peak-ap-only requires --limits-out\n");
        return 1;
    }
    if (mode == FRONTIER_MODE_GRID && !limits_in) {
        fprintf(stderr, "--grid-only requires --limits-in\n");
        return 1;
    }
    if (mode == FRONTIER_MODE_POINT && (!point_n_tp_set || !point_n_ap_set)) {
        fprintf(stderr, "--point-only requires --n-tp and --n-ap\n");
        return 1;
    }

    if (cfg.map_max == 0)
        cfg.map_max = htap_bench_effective_map_max(&cfg);

    limits_from_config(&lim, &cfg);

    if (mode == FRONTIER_MODE_GRID || mode == FRONTIER_MODE_PEAK_AP) {
        const char *merge_path = limits_in ? limits_in : limits_out;

        if (read_limits_file(merge_path, &existing) == 0) {
            if (!limits_config_matches(&existing, &cfg)) {
                fprintf(stderr, "existing limits config mismatch\n");
                return 1;
            }
            if (existing.has_max_tp)
                lim.max_tp = existing.max_tp;
            if (existing.has_max_ap)
                lim.max_ap = existing.max_ap;
            if (existing.has_peak_tp_throughput)
                lim.peak_tp_throughput = existing.peak_tp_throughput;
            if (existing.has_peak_ap_throughput)
                lim.peak_ap_throughput = existing.peak_ap_throughput;
            lim.has_max_tp = existing.has_max_tp;
            lim.has_max_ap = existing.has_max_ap;
            lim.has_peak_tp_throughput = existing.has_peak_tp_throughput;
            lim.has_peak_ap_throughput = existing.has_peak_ap_throughput;
        } else if (mode == FRONTIER_MODE_PEAK_AP) {
            fprintf(stderr, "failed to read limits for merge: %s\n",
                    merge_path);
            return 1;
        } else {
            fprintf(stderr, "failed to read limits: %s\n", limits_in);
            return 1;
        }
    }

    if (mode == FRONTIER_MODE_GRID) {
        if (!existing.has_max_tp || !existing.has_max_ap) {
            fprintf(stderr, "limits missing max_tp or max_ap\n");
            return 1;
        }
        max_tp = existing.max_tp;
        max_ap = existing.max_ap;
        if (max_tp_override)
            max_tp = max_tp_cli;
        if (max_ap_override)
            max_ap = max_ap_cli;
    }

    printf("=== bench/frontier ===\n");
    printf("tuples=%llu groups=%llu map_max=%llu warmup=%us "
           "measure_tp_ops=%llu measure_ap_queries=%llu timeout=%us seed=%u\n",
           (unsigned long long)cfg.num_tuples,
           (unsigned long long)cfg.num_groups,
           (unsigned long long)cfg.map_max,
           cfg.warmup_sec,
           (unsigned long long)cfg.measure_tp_ops,
           (unsigned long long)cfg.measure_ap_queries,
           cfg.measure_timeout_sec, cfg.seed);
    if (cfg.duration_sec > 0 && cfg.measure_tp_ops == 0 &&
        cfg.measure_ap_queries == 0)
        printf("  (legacy duration=%us)\n", cfg.duration_sec);

    if (probe_csv_path &&
        (mode == FRONTIER_MODE_PEAK_TP || mode == FRONTIER_MODE_PEAK_AP ||
         mode == FRONTIER_MODE_SATURATION)) {
        probe_csv = fopen(probe_csv_path, "w");
        if (!probe_csv) {
            perror("fopen probe-csv");
            return 1;
        }
        if (write_probe_csv_header(probe_csv) != 0) {
            fprintf(stderr, "probe csv header failed\n");
            fclose(probe_csv);
            return 1;
        }
    }

    if (csv_path &&
        (mode == FRONTIER_MODE_DEFAULT || mode == FRONTIER_MODE_GRID ||
         mode == FRONTIER_MODE_SATURATION)) {
        csv = fopen(csv_path, "w");
        if (!csv) {
            perror("fopen csv");
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
        if (write_csv_header(csv) != 0) {
            fprintf(stderr, "csv header failed\n");
            fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
    }

    memset(&rel, 0, sizeof(rel));
    if (mode == FRONTIER_MODE_POINT) {
        htap_bench_stats_t st;
        double setup_sec = 0.0;

        printf("--- point-only n_tp=%u n_ap=%u ---\n", (unsigned)point_n_tp,
               (unsigned)point_n_ap);
        fflush(stdout);
        if (rebuild_dataset(&rel, &dp, &cfg, &setup_sec) != 0) {
            fprintf(stderr, "setup failed\n");
            return 1;
        }
        printf("setup=%.2fs\n", setup_sec);
        fflush(stdout);
        if (run_point(&rel, &cfg, point_n_tp, point_n_ap, &st) != 0) {
            fprintf(stderr, "FAIL n_tp=%u n_ap=%u\n", (unsigned)point_n_tp,
                    (unsigned)point_n_ap);
            delete_relation(&rel);
            return 1;
        }
        print_point(point_n_tp, point_n_ap, &st);
        delete_relation(&rel);
        printf("PASS point n_tp=%u n_ap=%u\n", (unsigned)point_n_tp,
               (unsigned)point_n_ap);
        return 0;
    }

    if (mode != FRONTIER_MODE_GRID) {
        if (htap_bench_setup(&rel, &dp, &cfg) != 0) {
            fprintf(stderr, "setup failed\n");
            if (csv)
                fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
    }

    if (mode == FRONTIER_MODE_PEAK_TP ||
        (mode == FRONTIER_MODE_SATURATION && !smoke)) {
        double peak_metric = 0.0;
        printf("Finding peak TP clients...\n");
        if (htap_bench_find_peak(&rel, &cfg, 1, &max_tp, &peak_metric,
                                 probe_csv) != 0) {
            fprintf(stderr, "peak TP failed\n");
            delete_relation(&rel);
            if (csv)
                fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
        lim.max_tp = max_tp;
        lim.has_max_tp = 1;
        lim.peak_tp_throughput = peak_metric;
        lim.has_peak_tp_throughput = 1;
        printf("max_tp=%u peak_tp_throughput=%.2f\n", (unsigned)max_tp,
               peak_metric);
        if (limits_out && write_limits_file(limits_out, &lim) != 0) {
            fprintf(stderr, "write limits failed\n");
            delete_relation(&rel);
            if (csv)
                fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
        if (mode == FRONTIER_MODE_PEAK_TP) {
            delete_relation(&rel);
            if (probe_csv)
                fclose(probe_csv);
            printf("\nPASS: peak TP complete\n");
            return 0;
        }
    }

    if (mode == FRONTIER_MODE_PEAK_AP ||
        (mode == FRONTIER_MODE_SATURATION && !smoke)) {
        double peak_metric = 0.0;
        printf("Finding peak AP clients...\n");
        if (htap_bench_find_peak(&rel, &cfg, 0, &max_ap, &peak_metric,
                                 probe_csv) != 0) {
            fprintf(stderr, "peak AP failed\n");
            delete_relation(&rel);
            if (csv)
                fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
        lim.max_ap = max_ap;
        lim.has_max_ap = 1;
        lim.peak_ap_throughput = peak_metric;
        lim.has_peak_ap_throughput = 1;
        printf("max_ap=%u peak_ap_throughput=%.2f\n", (unsigned)max_ap,
               peak_metric);
        if (limits_out && write_limits_file(limits_out, &lim) != 0) {
            fprintf(stderr, "write limits failed\n");
            delete_relation(&rel);
            if (csv)
                fclose(csv);
            if (probe_csv)
                fclose(probe_csv);
            return 1;
        }
        if (mode == FRONTIER_MODE_PEAK_AP) {
            delete_relation(&rel);
            if (probe_csv)
                fclose(probe_csv);
            printf("\nPASS: peak AP complete\n");
            return 0;
        }
    }

    if (mode == FRONTIER_MODE_GRID) {
        printf("\n--- grid (max_tp=%u max_ap=%u, rebuild each point) ---\n",
               (unsigned)max_tp, (unsigned)max_ap);
        memset(&rel, 0, sizeof(rel));
        if (run_grid(&rel, &dp, &cfg, 0, max_tp, max_ap, csv) != 0) {
            delete_relation(&rel);
            if (csv)
                fclose(csv);
            return 1;
        }
        delete_relation(&rel);
        if (csv) {
            fclose(csv);
            printf("\nWrote %s\n", csv_path);
        }
        printf("\nPASS: grid complete\n");
        return 0;
    }

    if (mode == FRONTIER_MODE_PEAK_TP || mode == FRONTIER_MODE_PEAK_AP)
        return 0;

    printf("\n--- grid (rebuild each point) ---\n");
    if (run_grid(&rel, &dp, &cfg, smoke, max_tp, max_ap, csv) != 0) {
        delete_relation(&rel);
        if (csv)
            fclose(csv);
        if (probe_csv)
            fclose(probe_csv);
        return 1;
    }

    delete_relation(&rel);
    if (csv) {
        fclose(csv);
        printf("\nWrote %s\n", csv_path);
    }
    if (probe_csv)
        fclose(probe_csv);
    printf("\nPASS: frontier complete\n");
    return 0;
}

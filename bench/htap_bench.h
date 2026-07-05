/**
 * @file htap_bench.h
 * @brief Concurrent TP + AP benchmark driver (col_aggregate_visible AP path).
 */
#ifndef HTAP_BENCH_H
#define HTAP_BENCH_H

#include <stdint.h>
#include <stdio.h>

#include "generator.h"
#include "types.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct htap_bench_config_t {
    uint64_t num_tuples;
    uint64_t num_groups;
    /** Row-store mmap limit; 0 => num_tuples. */
    uint64_t map_max;
    double zipf_skew;
    unsigned seed;
    uint32_t n_tp;
    uint32_t n_ap;
    unsigned warmup_sec;
    /** Time-based measure window; used only when measure_tp_ops and measure_ap_queries are both 0. */
    unsigned duration_sec;
    /** Stop measure after this many committed TP ops (if n_tp > 0). 0 = not used. */
    uint64_t measure_tp_ops;
    /** Stop measure after this many completed AP queries (pure AP only; mixed runs ignore). */
    uint64_t measure_ap_queries;
    /** Safety cap on measure wall time when using count-based mode (0 = none). */
    unsigned measure_timeout_sec;
    double mix_insert;
    double mix_update;
    double mix_delete;
    uint32_t fill_nthreads;
} htap_bench_config_t;

typedef struct htap_bench_stats_t {
    uint64_t tp_committed_txns;
    uint64_t tp_committed_ops;
    uint64_t tp_aborted_txns;
    uint64_t ap_queries;
    /** Subset of ap_queries that used row-store fallback (COL_BUSY_ROW_FALLBACK). */
    uint64_t ap_row_fallback;
    uint64_t ap_merge_busy;
    double elapsed_sec;
    double tp_op_per_sec;
    double ap_qps;
} htap_bench_stats_t;

void htap_bench_default_config(htap_bench_config_t *cfg);

/** Default mmap slot limit when cfg->map_max is 0. */
uint64_t htap_bench_effective_map_max(const htap_bench_config_t *cfg);

int htap_bench_setup(relation_t *rel, dataset_params_t *dp,
                     const htap_bench_config_t *cfg);

/** Drop and recreate relation + txn state from cfg (fresh dataset). */
int htap_bench_rebuild(relation_t *rel, dataset_params_t *dp,
                       const htap_bench_config_t *cfg);

/** Run warmup + measure window with n_tp / n_ap client threads. */
int htap_bench_run(relation_t *rel, const htap_bench_config_t *cfg,
                   htap_bench_stats_t *out);

/**
 * Find peak client count for pure TP (ap=0) or pure AP (tp=0).
 * is_tp: 1 = transactional, 0 = analytical.
 * peak_metric_out: optional; best tp_op_per_sec or ap_qps observed.
 * probe_csv: optional; logs each probe as CSV rows (header not written).
 */
int htap_bench_find_peak(relation_t *rel, const htap_bench_config_t *base,
                         int is_tp, uint32_t *peak_out,
                         double *peak_metric_out, FILE *probe_csv);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_BENCH_H */

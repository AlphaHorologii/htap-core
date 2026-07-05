/**
 * @file htap_bench.c
 * @brief Mixed TP/AP workload driver for throughput frontier benchmarks.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "htap_bench.h"

#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "bench_timer.h"
#include "col_store.h"
#include "cpu_mapping.h"
#include "generator.h"
#include "txn.h"

typedef enum bench_phase_t {
    BENCH_PHASE_WARMUP = 0,
    BENCH_PHASE_MEASURE = 1
} bench_phase_t;

typedef struct shared_bench_t {
    relation_t *rel;
    const htap_bench_config_t *cfg;
    txn_workload_params_t wp;
    _Atomic bench_phase_t phase;
    _Atomic int stop;
    _Atomic uint64_t next_txn_id;
    pthread_mutex_t stats_mu;
    uint64_t tp_committed_txns;
    uint64_t tp_committed_ops;
    uint64_t tp_aborted_txns;
    uint64_t ap_queries;
    uint64_t ap_row_fallback;
    uint64_t ap_merge_busy;
    double measure_start;
    double measure_end;
} shared_bench_t;

static void
fill_dataset_params(dataset_params_t *dp, const htap_bench_config_t *cfg)
{
    memset(dp, 0, sizeof(*dp));
    dp->num_tuples = cfg->num_tuples;
    dp->num_groups = cfg->num_groups;
    dp->map_max = cfg->map_max;
    dp->zipf_skew = cfg->zipf_skew;
    dp->seed = cfg->seed;
    dp->nthreads = cfg->fill_nthreads ? cfg->fill_nthreads : 8u;
    dp->amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    dp->quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;
}

void
htap_bench_default_config(htap_bench_config_t *cfg)
{
    memset(cfg, 0, sizeof(*cfg));
    cfg->num_tuples = 1000000ull;
    cfg->num_groups = 10000ull;
    cfg->zipf_skew = 0.0;
    cfg->seed = 42u;
    cfg->n_tp = 4u;
    cfg->n_ap = 1u;
    cfg->warmup_sec = 0u;
    cfg->duration_sec = 0u;
    cfg->measure_tp_ops = 2000000ull;
    cfg->measure_ap_queries = 20000ull;
    cfg->measure_timeout_sec = 600u;
    cfg->mix_insert = 0.2;
    cfg->mix_update = 0.8;
    cfg->mix_delete = 0.0;
    cfg->fill_nthreads = 8u;
}

uint64_t
htap_bench_effective_map_max(const htap_bench_config_t *cfg)
{
    if (!cfg)
        return 0;
    if (cfg->map_max != 0)
        return cfg->map_max;
    return row_map_max_slots(cfg->num_tuples);
}

int
htap_bench_setup(relation_t *rel, dataset_params_t *dp,
                 const htap_bench_config_t *cfg)
{
    if (!rel || !dp || !cfg)
        return -1;

    fill_dataset_params(dp, cfg);
    if (validate_params(dp) != 0)
        return -1;
    if (create_dataset(rel, dp) != 0)
        return -1;
    if (relation_init_txn(rel, dp) != 0) {
        delete_relation(rel);
        return -1;
    }
    return 0;
}

int
htap_bench_rebuild(relation_t *rel, dataset_params_t *dp,
                   const htap_bench_config_t *cfg)
{
    if (!rel || !dp || !cfg)
        return -1;
    delete_relation(rel);
    memset(rel, 0, sizeof(*rel));
    return htap_bench_setup(rel, dp, cfg);
}

static void *
tp_client_thread(void *arg)
{
    shared_bench_t *sh = (shared_bench_t *)arg;
    txn_workload_ctx_t *ctx;
    txn_workload_result_t one;

    ctx = txn_workload_ctx_alloc();
    if (!ctx)
        return NULL;

    for (;;) {
        bench_phase_t ph;
        uint64_t txn_id;

        if (atomic_load_explicit(&sh->stop, memory_order_acquire))
            break;

        ph = atomic_load_explicit(&sh->phase, memory_order_acquire);
        if (ph == BENCH_PHASE_WARMUP || ph == BENCH_PHASE_MEASURE) {
            txn_id = atomic_fetch_add_explicit(&sh->next_txn_id, 1,
                                               memory_order_relaxed);
            if (txn_run_workload_txn(sh->rel, &sh->wp, txn_id, ctx, &one) != 0)
                continue;

            if (ph != BENCH_PHASE_MEASURE)
                continue;

            pthread_mutex_lock(&sh->stats_mu);
            if (one.committed) {
                sh->tp_committed_txns++;
                sh->tp_committed_ops += one.nops;
            } else {
                sh->tp_aborted_txns++;
            }
            pthread_mutex_unlock(&sh->stats_mu);
        } else {
            sched_yield();
        }
    }

    txn_workload_ctx_free(ctx);
    return NULL;
}

static void *
ap_client_thread(void *arg)
{
    shared_bench_t *sh = (shared_bench_t *)arg;
    group_result_t *results;

    results = (group_result_t *)calloc((size_t)sh->rel->num_groups,
                                       sizeof(group_result_t));
    if (!results)
        return NULL;

    for (;;) {
        bench_phase_t ph;
        int rv;

        if (atomic_load_explicit(&sh->stop, memory_order_acquire))
            break;

        ph = atomic_load_explicit(&sh->phase, memory_order_acquire);
        if (ph != BENCH_PHASE_WARMUP && ph != BENCH_PHASE_MEASURE) {
            sched_yield();
            continue;
        }

        rv = col_aggregate_visible(sh->rel, results);
        if (rv == COL_ERR_MERGE_BUSY) {
            if (ph == BENCH_PHASE_MEASURE) {
                pthread_mutex_lock(&sh->stats_mu);
                sh->ap_merge_busy++;
                pthread_mutex_unlock(&sh->stats_mu);
            }
            continue;
        }
        if (rv != COL_OK && rv != COL_BUSY_ROW_FALLBACK)
            continue;

        if (ph == BENCH_PHASE_MEASURE) {
            volatile uint64_t sink = results[0].count;
            (void)sink;
            pthread_mutex_lock(&sh->stats_mu);
            sh->ap_queries++;
            if (rv == COL_BUSY_ROW_FALLBACK)
                sh->ap_row_fallback++;
            pthread_mutex_unlock(&sh->stats_mu);
        }
    }

    free(results);
    return NULL;
}

static int
spawn_threads(shared_bench_t *sh, pthread_t **tid_out, uint32_t *n_out)
{
    uint32_t n_tp = sh->cfg->n_tp;
    uint32_t n_ap = sh->cfg->n_ap;
    uint32_t total = n_tp + n_ap;
    pthread_t *tid;
    pthread_attr_t attr;
    cpu_set_t set;
    uint32_t i;
    uint32_t slot = 0;

    if (total == 0) {
        *tid_out = NULL;
        *n_out = 0;
        return 0;
    }

    tid = (pthread_t *)calloc((size_t)total, sizeof(pthread_t));
    if (!tid)
        return -1;

    pthread_attr_init(&attr);

    for (i = 0; i < n_tp; i++) {
        CPU_ZERO(&set);
        CPU_SET(get_cpu_id((int)slot), &set);
        pthread_attr_setaffinity_np(&attr, sizeof(cpu_set_t), &set);
        if (pthread_create(&tid[slot], &attr, tp_client_thread, sh) != 0) {
            uint32_t j;
            atomic_store_explicit(&sh->stop, 1, memory_order_release);
            for (j = 0; j < slot; j++)
                pthread_join(tid[j], NULL);
            pthread_attr_destroy(&attr);
            free(tid);
            return -1;
        }
        slot++;
    }

    for (i = 0; i < n_ap; i++) {
        CPU_ZERO(&set);
        CPU_SET(get_cpu_id((int)slot), &set);
        pthread_attr_setaffinity_np(&attr, sizeof(cpu_set_t), &set);
        if (pthread_create(&tid[slot], &attr, ap_client_thread, sh) != 0) {
            uint32_t j;
            atomic_store_explicit(&sh->stop, 1, memory_order_release);
            for (j = 0; j < slot; j++)
                pthread_join(tid[j], NULL);
            pthread_attr_destroy(&attr);
            free(tid);
            return -1;
        }
        slot++;
    }

    pthread_attr_destroy(&attr);
    *tid_out = tid;
    *n_out = total;
    return 0;
}

static void
join_threads(pthread_t *tid, uint32_t n, shared_bench_t *sh)
{
    uint32_t i;

    atomic_store_explicit(&sh->stop, 1, memory_order_release);
    for (i = 0; i < n; i++)
        pthread_join(tid[i], NULL);
    free(tid);
}

static int
use_count_measure(const htap_bench_config_t *cfg)
{
    return cfg && (cfg->measure_tp_ops > 0 || cfg->measure_ap_queries > 0);
}

static int
measure_targets_met(const htap_bench_config_t *cfg, shared_bench_t *sh)
{
    uint64_t tp_ops;
    uint64_t ap_q;

    pthread_mutex_lock(&sh->stats_mu);
    tp_ops = sh->tp_committed_ops;
    ap_q = sh->ap_queries;
    pthread_mutex_unlock(&sh->stats_mu);

    /*
     * Mixed TP+AP (grid / frontier): stop when TP hits its target; AP keeps
     * running until then and ap_queries at stop is whatever completed in the
     * same window (no separate AP quota).
     */
    if (cfg->n_tp > 0 && cfg->n_ap > 0)
        return cfg->measure_tp_ops > 0 && tp_ops >= cfg->measure_tp_ops;

    if (cfg->n_tp > 0)
        return cfg->measure_tp_ops == 0 ||
               tp_ops >= cfg->measure_tp_ops;

    if (cfg->n_ap > 0)
        return cfg->measure_ap_queries == 0 ||
               ap_q >= cfg->measure_ap_queries;

    return 1;
}

static void
wait_measure_window(const htap_bench_config_t *cfg, shared_bench_t *sh,
                    double *wall0_out, double *wall1_out)
{
    double wall0;
    double wall1;

    wall0 = bench_now_sec();
    sh->measure_start = wall0;

    if (use_count_measure(cfg)) {
        for (;;) {
            double now = bench_now_sec();

            if (cfg->measure_timeout_sec > 0 &&
                now - wall0 >= (double)cfg->measure_timeout_sec)
                break;
            if (measure_targets_met(cfg, sh))
                break;
            usleep(1000);
        }
    } else if (cfg->duration_sec > 0) {
        sleep(cfg->duration_sec);
    }

    wall1 = bench_now_sec();
    sh->measure_end = wall1;
    if (wall0_out)
        *wall0_out = wall0;
    if (wall1_out)
        *wall1_out = wall1;
}

int
htap_bench_run(relation_t *rel, const htap_bench_config_t *cfg,
               htap_bench_stats_t *out)
{
    shared_bench_t sh;
    dataset_params_t dp;
    pthread_t *tid = NULL;
    uint32_t nthreads = 0;
    double wall0;
    double wall1;

    if (!rel || !cfg || !out || !rel->txn_state)
        return -1;

    memset(&sh, 0, sizeof(sh));
    sh.rel = rel;
    sh.cfg = cfg;
    fill_dataset_params(&dp, cfg);
    memset(&sh.wp, 0, sizeof(sh.wp));
    sh.wp.txn_count = UINT64_MAX;
    sh.wp.mix_insert = cfg->mix_insert;
    sh.wp.mix_update = cfg->mix_update;
    sh.wp.mix_delete = cfg->mix_delete;
    sh.wp.txn_ops_min = 1;
    sh.wp.txn_ops_max = 1;
    sh.wp.zipf_skew = cfg->zipf_skew;
    sh.wp.seed = cfg->seed + 17u;
    sh.wp.row_gen = dp;
    atomic_init(&sh.next_txn_id, 0);
    atomic_init(&sh.phase, BENCH_PHASE_WARMUP);
    atomic_init(&sh.stop, 0);
    pthread_mutex_init(&sh.stats_mu, NULL);

    if (spawn_threads(&sh, &tid, &nthreads) != 0) {
        pthread_mutex_destroy(&sh.stats_mu);
        return -1;
    }

    if (cfg->warmup_sec > 0)
        sleep(cfg->warmup_sec);

    pthread_mutex_lock(&sh.stats_mu);
    sh.tp_committed_txns = 0;
    sh.tp_committed_ops = 0;
    sh.tp_aborted_txns = 0;
    sh.ap_queries = 0;
    sh.ap_row_fallback = 0;
    sh.ap_merge_busy = 0;
    pthread_mutex_unlock(&sh.stats_mu);
    atomic_store_explicit(&sh.next_txn_id, 0, memory_order_relaxed);

    atomic_store_explicit(&sh.phase, BENCH_PHASE_MEASURE, memory_order_release);
    wait_measure_window(cfg, &sh, &wall0, &wall1);

    join_threads(tid, nthreads, &sh);
    pthread_mutex_destroy(&sh.stats_mu);

    memset(out, 0, sizeof(*out));
    out->tp_committed_txns = sh.tp_committed_txns;
    out->tp_committed_ops = sh.tp_committed_ops;
    out->tp_aborted_txns = sh.tp_aborted_txns;
    out->ap_queries = sh.ap_queries;
    out->ap_row_fallback = sh.ap_row_fallback;
    out->ap_merge_busy = sh.ap_merge_busy;
    out->elapsed_sec = wall1 - wall0;
    if (out->elapsed_sec > 0.0) {
        out->tp_op_per_sec = (double)out->tp_committed_ops / out->elapsed_sec;
        out->ap_qps = (double)out->ap_queries / out->elapsed_sec;
    }
    return 0;
}

static double
throughput_metric(const htap_bench_stats_t *st, int is_tp)
{
    if (is_tp)
        return st->tp_op_per_sec;
    return st->ap_qps;
}

static int
improved_enough(double prev, double cur)
{
    if (prev <= 0.0)
        return cur > 0.0;
    return (cur - prev) > 0.05 * prev;
}

static void
write_probe_row(FILE *probe_csv, const char *phase, uint32_t clients,
                const htap_bench_stats_t *st)
{
    if (!probe_csv || !st)
        return;
    fprintf(probe_csv, "%s,%u,%.6f,%.6f,%.6f\n", phase, (unsigned)clients,
            st->tp_op_per_sec, st->ap_qps, st->elapsed_sec);
    fflush(probe_csv);
}

int
htap_bench_find_peak(relation_t *rel, const htap_bench_config_t *base,
                     int is_tp, uint32_t *peak_out, double *peak_metric_out,
                     FILE *probe_csv)
{
    htap_bench_config_t cfg;
    htap_bench_stats_t st;
    double prev_tp = 0.0;
    double cur_tp = 0.0;
    uint32_t prev_peak = 1;
    uint32_t clients = 8;
    int i;
    const char *kind = is_tp ? "TP" : "AP";
    const char *metric = is_tp ? "op/s" : "qps";

    dataset_params_t dp;

    if (!rel || !base || !peak_out)
        return -1;

    printf("[peak-%s] coarse search (clients += 8) ...\n", kind);
    fflush(stdout);

    cfg = *base;
    if (cfg.map_max == 0)
        cfg.map_max = htap_bench_effective_map_max(&cfg);
    if (is_tp) {
        cfg.n_tp = 1;
        cfg.n_ap = 0;
    } else {
        cfg.n_tp = 0;
        cfg.n_ap = 1;
    }

    if (htap_bench_rebuild(rel, &dp, &cfg) != 0)
        return -1;
    if (htap_bench_run(rel, &cfg, &st) != 0)
        return -1;
    prev_tp = throughput_metric(&st, is_tp);
    prev_peak = 1;
    write_probe_row(probe_csv, "baseline", prev_peak, &st);
    printf("[peak-%s] clients=%u  %s=%.2f  (baseline)\n", kind,
           (unsigned)prev_peak, metric, prev_tp);
    fflush(stdout);

    for (i = 2; i <= 64; i++) {
        clients = (uint32_t)i * 8u;
        if (is_tp)
            cfg.n_tp = clients;
        else
            cfg.n_ap = clients;

        printf("[peak-%s] probing clients=%u ...\n", kind, (unsigned)clients);
        fflush(stdout);

        if (htap_bench_rebuild(rel, &dp, &cfg) != 0)
            return -1;
        if (htap_bench_run(rel, &cfg, &st) != 0)
            return -1;
        cur_tp = throughput_metric(&st, is_tp);
        write_probe_row(probe_csv, "coarse", clients, &st);
        printf("[peak-%s] clients=%u  %s=%.2f  (prev=%.2f)\n", kind,
               (unsigned)clients, metric, cur_tp, prev_tp);
        fflush(stdout);
        if (improved_enough(prev_tp, cur_tp)) {
            prev_tp = cur_tp;
            prev_peak = clients;
        } else {
            printf("[peak-%s] coarse stop at clients=%u\n", kind,
                   (unsigned)clients);
            fflush(stdout);
            break;
        }
    }

    printf("[peak-%s] fine search from %u (+1..+32) ...\n", kind,
           (unsigned)prev_peak);
    fflush(stdout);

    for (i = 1; i <= 32; i++) {
        clients = prev_peak + (uint32_t)i;
        if (is_tp)
            cfg.n_tp = clients;
        else
            cfg.n_ap = clients;

        printf("[peak-%s] probing clients=%u ...\n", kind, (unsigned)clients);
        fflush(stdout);

        if (htap_bench_rebuild(rel, &dp, &cfg) != 0)
            return -1;
        if (htap_bench_run(rel, &cfg, &st) != 0)
            return -1;
        cur_tp = throughput_metric(&st, is_tp);
        write_probe_row(probe_csv, "fine", clients, &st);
        printf("[peak-%s] clients=%u  %s=%.2f  (prev=%.2f)\n", kind,
               (unsigned)clients, metric, cur_tp, prev_tp);
        fflush(stdout);
        if (improved_enough(prev_tp, cur_tp)) {
            prev_tp = cur_tp;
            prev_peak = clients;
        } else {
            printf("[peak-%s] fine stop at clients=%u\n", kind,
                   (unsigned)clients);
            fflush(stdout);
            break;
        }
    }

    printf("[peak-%s] peak=%u  %s=%.2f\n", kind, (unsigned)prev_peak, metric,
           prev_tp);
    fflush(stdout);

    *peak_out = prev_peak;
    if (peak_metric_out)
        *peak_metric_out = prev_tp;
    return 0;
}

/**
 * @file generator.c
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <sched.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "htap_config.h"
#include "htap_core.h"
#include "cpu_mapping.h"
#include "genzipf.h"
#include "row_gen.h"
#include "generator.h"
#include "txn.h"

static uint64_t
hash_u64(uint64_t x)
{
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}

static uint64_t
hash_double(double d)
{
    uint64_t u;
    memcpy(&u, &d, sizeof(u));
    return hash_u64(u);
}

uint64_t
row_map_max_slots(uint64_t num_tuples)
{
    uint64_t extra;

    if (num_tuples == 0)
        return 0;
    extra = (uint64_t)((double)num_tuples * HTAP_ROW_MAP_MAX_RATIO);
    if (extra < (uint64_t)HTAP_ROW_MAP_MIN_SLOTS)
        extra = (uint64_t)HTAP_ROW_MAP_MIN_SLOTS;
    return num_tuples + extra;
}

int
validate_params(const dataset_params_t *params)
{
    if (!params)
        return -1;
    if (params->num_tuples == 0 || params->num_groups == 0)
        return -1;
    if (params->nthreads == 0)
        return -1;
    if (params->zipf_skew < 0.0)
        return -1;
    if (params->zipf_skew > 0.0 && params->zipf_skew <= 1.0)
        return -1;
    if (params->amount_mod <= 0 || params->quantity_mod <= 0)
        return -1;
    if (params->map_max != 0 && params->map_max < params->num_tuples)
        return -1;
    return 0;
}

struct fill_arg {
    row_t *rows;
    uint64_t start;
    uint64_t count;
    const dataset_params_t *params;
    int measures_only;
};

static void *
fill_thread(void *arg)
{
    struct fill_arg *a = (struct fill_arg *)arg;
    uint64_t i;

    if (a->measures_only) {
        for (i = 0; i < a->count; i++) {
            row_t *row = &a->rows[a->start + i];
            row->_pad = 0;
            row_fill_measures(row, a->params, a->start + i);
        }
    } else {
        for (i = 0; i < a->count; i++)
            row_fill_uniform(&a->rows[a->start + i], a->params, a->start + i);
    }

    return NULL;
}

static int
parallel_fill(relation_t *relation, const dataset_params_t *params,
              int measures_only)
{
    uint32_t nthreads = params->nthreads;
    uint64_t num_tuples = relation->num_tuples;
    pthread_t *tid;
    struct fill_arg *args;
    pthread_attr_t attr;
    cpu_set_t set;
    uint64_t offset = 0;
    uint32_t i;
    int rv;

    if (nthreads > 1 && num_tuples < (uint64_t)nthreads)
        nthreads = (uint32_t)num_tuples;
    if (nthreads <= 1) {
        struct fill_arg a;
        a.rows = relation->rows;
        a.start = 0;
        a.count = num_tuples;
        a.params = params;
        a.measures_only = measures_only;
        fill_thread(&a);
        return 0;
    }

    tid = (pthread_t *)malloc(nthreads * sizeof(pthread_t));
    args = (struct fill_arg *)malloc(nthreads * sizeof(*args));
    if (!tid || !args) {
        free(tid);
        free(args);
        return -1;
    }

    pthread_attr_init(&attr);

    for (i = 0; i < nthreads; i++) {
        uint64_t chunk = num_tuples / nthreads;
        uint64_t cnt = (i == nthreads - 1) ? (num_tuples - offset) : chunk;

        args[i].rows = relation->rows;
        args[i].start = offset;
        args[i].count = cnt;
        args[i].params = params;
        args[i].measures_only = measures_only;

        offset += cnt;

        CPU_ZERO(&set);
        CPU_SET(get_cpu_id((int)i), &set);
        pthread_attr_setaffinity_np(&attr, sizeof(cpu_set_t), &set);

        rv = pthread_create(&tid[i], &attr, fill_thread, &args[i]);
        if (rv) {
            uint32_t j;
            for (j = 0; j < i; j++)
                pthread_join(tid[j], NULL);
            pthread_attr_destroy(&attr);
            free(tid);
            free(args);
            return -1;
        }
    }

    for (i = 0; i < nthreads; i++)
        pthread_join(tid[i], NULL);

    pthread_attr_destroy(&attr);
    free(tid);
    free(args);
    return 0;
}

int
dataset_prepare_mmap(relation_t *relation,
                         const dataset_params_t *params)
{
    dataset_params_t local;

    if (!relation || !params)
        return -1;

    memset(relation, 0, sizeof(*relation));

    local = *params;
    if (local.amount_mod <= 0)
        local.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    if (local.quantity_mod <= 0)
        local.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    if (validate_params(&local) != 0)
        return -1;

    relation->num_tuples = local.num_tuples;
    relation->num_groups = local.num_groups;
    relation->capacity = local.num_tuples;
    relation->map_max =
        local.map_max ? local.map_max : local.num_tuples;
    relation_next_row_id_store(relation, local.num_tuples);

    return htap_row_store_create(&relation->rows, &relation->map_bytes,
                                 relation->map_max, relation->capacity);
}

int
dataset_fill_rows(relation_t *relation,
                      const dataset_params_t *params)
{
    dataset_params_t local;
    int32_t *zipf_keys = NULL;
    uint64_t i;

    if (!relation || !params || !relation->rows)
        return -1;

    local = *params;
    if (local.amount_mod <= 0)
        local.amount_mod = HTAP_DEFAULT_AMOUNT_MOD;
    if (local.quantity_mod <= 0)
        local.quantity_mod = HTAP_DEFAULT_QUANTITY_MOD;

    if (validate_params(&local) != 0)
        return -1;

    seed_generator(local.seed);

    if (local.zipf_skew > 0.0) {
        if (local.num_groups > (uint64_t)UINT32_MAX)
            return -1;

        zipf_keys =
            (int32_t *)malloc((size_t)local.num_tuples * sizeof(int32_t));
        if (!zipf_keys)
            return -1;

        if (gen_zipf_i32((unsigned)local.num_tuples,
                         (unsigned)local.num_groups, local.zipf_skew,
                         zipf_keys) != 0) {
            free(zipf_keys);
            return -1;
        }

        for (i = 0; i < local.num_tuples; i++) {
            relation->rows[i].group_key = zipf_keys[i];
            relation->rows[i]._pad = 0;
        }
        free(zipf_keys);

        if (parallel_fill(relation, &local, 1) != 0)
            return -1;
    } else {
        if (parallel_fill(relation, &local, 0) != 0)
            return -1;
    }

    return 0;
}

int
create_dataset(relation_t *relation,
                   const dataset_params_t *params)
{
    if (dataset_prepare_mmap(relation, params) != 0)
        return -1;
    if (dataset_fill_rows(relation, params) != 0) {
        delete_relation(relation);
        return -1;
    }
    return 0;
}

void
delete_relation(relation_t *relation)
{
    if (!relation)
        return;
    relation_fini_txn(relation);
    htap_row_store_destroy(relation->rows, relation->map_bytes);
    memset(relation, 0, sizeof(*relation));
}

int
reference_aggregate(const relation_t *relation,
                        group_result_t *results)
{
    uint64_t g;
    uint64_t i;

    if (!relation || !relation->rows || !results)
        return -1;

    if (relation->txn_state)
        return aggregate_visible(relation, results);

    memset(results, 0,
           (size_t)relation->num_groups * sizeof(group_result_t));

    for (i = 0; i < relation->num_tuples; i++) {
        const row_t *row = &relation->rows[i];
        int32_t key = row->group_key;

        if (key < 1 || (uint64_t)key > relation->num_groups)
            return -1;

        g = (uint64_t)key - 1;
        results[g].sum_amount += row->amount;
        results[g].sum_quantity += row->quantity;
        results[g].sum_score += row->score;
        results[g].count++;
    }

    for (g = 0; g < relation->num_groups; g++) {
        if (results[g].count > 0)
            results[g].avg_score =
                results[g].sum_score / (double)results[g].count;
        else
            results[g].avg_score = 0.0;
    }

    return 0;
}

int
checksum_from_results(const group_result_t *results, uint64_t num_groups,
                          uint64_t *out)
{
    uint64_t h = 0;
    uint64_t g;

    if (!results || !out)
        return -1;

    for (g = 0; g < num_groups; g++) {
        h = hash_u64(h ^ (uint64_t)results[g].sum_amount);
        h = hash_u64(h ^ (uint64_t)results[g].sum_quantity);
        h = hash_u64(h ^ results[g].count);
        h = hash_u64(h ^ hash_double(results[g].avg_score));
    }

    *out = h;
    return 0;
}

int
compute_checksum(const relation_t *relation, uint64_t *out)
{
    group_result_t *results;

    if (!relation || !out)
        return -1;

    results = (group_result_t *)calloc(
        (size_t)relation->num_groups, sizeof(group_result_t));
    if (!results)
        return -1;

    if (reference_aggregate(relation, results) != 0) {
        free(results);
        return -1;
    }

    if (checksum_from_results(results, relation->num_groups, out) != 0) {
        free(results);
        return -1;
    }

    free(results);
    return 0;
}

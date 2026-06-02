/**
 * @file agg_generator.c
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
#include "agg_generator.h"

#define FIELD_SEED_GROUP 0x9e3779b9u
#define FIELD_SEED_AMOUNT 0x85ebca6bu
#define FIELD_SEED_QUANTITY 0xc2b2ae35u
#define FIELD_SEED_SCORE 0x27d4eb2fu
#define FIELD_SEED_PAYLOAD 0x165667b1u

static uint32_t
mix_seed(unsigned base, unsigned tag)
{
    return base ^ (tag * 2654435761u);
}

static uint32_t
hash32(uint32_t x)
{
    x ^= x >> 16;
    x *= 0x7feb352du;
    x ^= x >> 15;
    x *= 0x846ca68bu;
    x ^= x >> 16;
    return x;
}

/** Per-row, per-field deterministic RNG (parallel-safe). */
static uint32_t
row_rand_u32(const agg_dataset_params_t *params, unsigned field_tag,
             uint64_t row_index)
{
    uint32_t s = mix_seed(params->seed + (unsigned)row_index, field_tag);

    s = hash32(s ^ (uint32_t)row_index);
    s = hash32(s ^ (uint32_t)(row_index >> 32));
    return s;
}

static int32_t
row_group_key(const agg_dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_GROUP, row_index);
    return (int32_t)(1 + (r % (uint32_t)params->num_groups));
}

static int64_t
row_amount(const agg_dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_AMOUNT, row_index);
    return (int64_t)(r % (uint32_t)params->amount_mod);
}

static int64_t
row_quantity(const agg_dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_QUANTITY, row_index);
    return (int64_t)(r % (uint32_t)params->quantity_mod);
}

static double
row_score(const agg_dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_SCORE, row_index);
    return (double)r / 4294967296.0;
}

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

int
agg_validate_params(const agg_dataset_params_t *params)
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
    return 0;
}

static void
fill_payload(agg_row_t *row, const agg_dataset_params_t *params,
             uint64_t row_index)
{
    size_t off;

    for (off = 0; off < sizeof(row->payload); off++) {
        uint32_t r = row_rand_u32(params, FIELD_SEED_PAYLOAD,
                                  row_index * sizeof(row->payload) + off);
        row->payload[off] = (uint8_t)(r & 0xff);
    }
}

static void
fill_measures(agg_row_t *row, const agg_dataset_params_t *params,
              uint64_t row_index)
{
    row->amount = row_amount(params, row_index);
    row->quantity = row_quantity(params, row_index);
    row->score = row_score(params, row_index);
    fill_payload(row, params, row_index);
}

static void
fill_row_uniform(agg_row_t *row, const agg_dataset_params_t *params,
                 uint64_t row_index)
{
    row->group_key = row_group_key(params, row_index);
    row->_pad = 0;
    row->amount = row_amount(params, row_index);
    row->quantity = row_quantity(params, row_index);
    row->score = row_score(params, row_index);
    fill_payload(row, params, row_index);
}

struct agg_fill_arg {
    agg_row_t *rows;
    uint64_t start;
    uint64_t count;
    const agg_dataset_params_t *params;
    int measures_only;
};

static void *
agg_fill_thread(void *arg)
{
    struct agg_fill_arg *a = (struct agg_fill_arg *)arg;
    uint64_t i;

    if (a->measures_only) {
        for (i = 0; i < a->count; i++) {
            agg_row_t *row = &a->rows[a->start + i];
            row->_pad = 0;
            fill_measures(row, a->params, a->start + i);
        }
    } else {
        for (i = 0; i < a->count; i++)
            fill_row_uniform(&a->rows[a->start + i], a->params, a->start + i);
    }

    return NULL;
}

static int
parallel_fill(agg_relation_t *relation, const agg_dataset_params_t *params,
              int measures_only)
{
    uint32_t nthreads = params->nthreads;
    uint64_t num_tuples = relation->num_tuples;
    pthread_t *tid;
    struct agg_fill_arg *args;
    pthread_attr_t attr;
    cpu_set_t set;
    uint64_t offset = 0;
    uint32_t i;
    int rv;

    if (nthreads > 1 && num_tuples < (uint64_t)nthreads)
        nthreads = (uint32_t)num_tuples;
    if (nthreads <= 1) {
        struct agg_fill_arg a;
        a.rows = relation->rows;
        a.start = 0;
        a.count = num_tuples;
        a.params = params;
        a.measures_only = measures_only;
        agg_fill_thread(&a);
        return 0;
    }

    tid = (pthread_t *)malloc(nthreads * sizeof(pthread_t));
    args = (struct agg_fill_arg *)malloc(nthreads * sizeof(*args));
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

        rv = pthread_create(&tid[i], &attr, agg_fill_thread, &args[i]);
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
agg_create_dataset(agg_relation_t *relation,
                   const agg_dataset_params_t *params)
{
    agg_dataset_params_t local;
    size_t bytes;
    int32_t *zipf_keys = NULL;
    uint64_t i;

    if (!relation || !params)
        return -1;

    local = *params;
    if (local.amount_mod <= 0)
        local.amount_mod = HTAP_AGG_DEFAULT_AMOUNT_MOD;
    if (local.quantity_mod <= 0)
        local.quantity_mod = HTAP_AGG_DEFAULT_QUANTITY_MOD;

    if (agg_validate_params(&local) != 0)
        return -1;

    seed_generator(local.seed);

    relation->num_tuples = local.num_tuples;
    relation->num_groups = local.num_groups;

    bytes = (size_t)local.num_tuples * sizeof(agg_row_t) + RELATION_PADDING;
    relation->rows = (agg_row_t *)htap_alloc_aligned(bytes);
    if (!relation->rows)
        return -1;

    if (local.zipf_skew > 0.0) {
        if (local.num_groups > (uint64_t)UINT32_MAX)
            return -1;

        zipf_keys =
            (int32_t *)malloc((size_t)local.num_tuples * sizeof(int32_t));
        if (!zipf_keys) {
            agg_delete_relation(relation);
            return -1;
        }

        if (gen_zipf_i32((unsigned)local.num_tuples,
                         (unsigned)local.num_groups, local.zipf_skew,
                         zipf_keys) != 0) {
            free(zipf_keys);
            agg_delete_relation(relation);
            return -1;
        }

        for (i = 0; i < local.num_tuples; i++) {
            relation->rows[i].group_key = zipf_keys[i];
            relation->rows[i]._pad = 0;
        }
        free(zipf_keys);

        if (parallel_fill(relation, &local, 1) != 0) {
            agg_delete_relation(relation);
            return -1;
        }
    } else {
        if (parallel_fill(relation, &local, 0) != 0) {
            agg_delete_relation(relation);
            return -1;
        }
    }

    return 0;
}

void
agg_delete_relation(agg_relation_t *relation)
{
    if (!relation)
        return;
    free(relation->rows);
    relation->rows = NULL;
    relation->num_tuples = 0;
    relation->num_groups = 0;
}

int
agg_reference_aggregate(const agg_relation_t *relation,
                      agg_group_result_t *results)
{
    uint64_t g;
    uint64_t i;

    if (!relation || !relation->rows || !results)
        return -1;

    memset(results, 0,
           (size_t)relation->num_groups * sizeof(agg_group_result_t));

    for (i = 0; i < relation->num_tuples; i++) {
        const agg_row_t *row = &relation->rows[i];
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
agg_checksum_from_results(const agg_group_result_t *results, uint64_t num_groups,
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
agg_compute_checksum(const agg_relation_t *relation, uint64_t *out)
{
    agg_group_result_t *results;

    if (!relation || !out)
        return -1;

    results = (agg_group_result_t *)calloc(
        (size_t)relation->num_groups, sizeof(agg_group_result_t));
    if (!results)
        return -1;

    if (agg_reference_aggregate(relation, results) != 0) {
        free(results);
        return -1;
    }

    if (agg_checksum_from_results(results, relation->num_groups, out) != 0) {
        free(results);
        return -1;
    }

    free(results);
    return 0;
}

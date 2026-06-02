/**
 * @file agg_hash.c
 * @brief Open-addressing hash table GROUP BY aggregation.
 */
#include <stdlib.h>
#include <string.h>

#include "agg_hash.h"

typedef struct agg_hash_slot_t {
    int32_t key;
    int64_t sum_amount;
    int64_t sum_quantity;
    double sum_score;
    uint64_t count;
} agg_hash_slot_t;

typedef struct agg_hash_table_t {
    agg_hash_slot_t *slots;
    uint64_t capacity;
    uint64_t num_groups;
} agg_hash_table_t;

static uint64_t
next_pow2_u64(uint64_t x)
{
    x--;
    x |= x >> 1;
    x |= x >> 2;
    x |= x >> 4;
    x |= x >> 8;
    x |= x >> 16;
    x |= x >> 32;
    return x + 1;
}

static uint32_t
hash_i32(int32_t key)
{
    uint32_t x = (uint32_t)key;

    x ^= x >> 16;
    x *= 0x7feb352du;
    x ^= x >> 15;
    x *= 0x846ca68bu;
    x ^= x >> 16;
    return x;
}

static agg_hash_table_t *
agg_hash_create(uint64_t num_groups)
{
    agg_hash_table_t *ht;
    uint64_t cap;

    if (num_groups == 0)
        return NULL;

    cap = next_pow2_u64(num_groups * 2);
    if (cap < 16)
        cap = 16;

    ht = (agg_hash_table_t *)malloc(sizeof(*ht));
    if (!ht)
        return NULL;

    ht->slots = (agg_hash_slot_t *)calloc((size_t)cap, sizeof(agg_hash_slot_t));
    if (!ht->slots) {
        free(ht);
        return NULL;
    }

    ht->capacity = cap;
    ht->num_groups = num_groups;
    return ht;
}

static void
agg_hash_destroy(agg_hash_table_t *ht)
{
    if (!ht)
        return;
    free(ht->slots);
    free(ht);
}

static agg_hash_slot_t *
agg_hash_find(agg_hash_table_t *ht, int32_t key, int create)
{
    uint64_t mask = ht->capacity - 1;
    uint64_t i = (uint64_t)hash_i32(key) & mask;

    for (;;) {
        agg_hash_slot_t *slot = &ht->slots[i];

        if (slot->key == 0) {
            if (!create)
                return NULL;
            slot->key = key;
            return slot;
        }
        if (slot->key == key)
            return slot;

        i = (i + 1) & mask;
    }
}

static int
agg_hash_update_slot(agg_hash_slot_t *slot, int64_t amount, int64_t quantity,
                     double score)
{
    slot->sum_amount += amount;
    slot->sum_quantity += quantity;
    slot->sum_score += score;
    slot->count++;
    return 0;
}

static int
agg_hash_flush(const agg_hash_table_t *ht, agg_group_result_t *results)
{
    uint64_t i;

    for (i = 0; i < ht->capacity; i++) {
        const agg_hash_slot_t *slot = &ht->slots[i];
        uint64_t g;

        if (slot->key == 0)
            continue;

        if (slot->key < 1 || (uint64_t)slot->key > ht->num_groups)
            return -1;

        g = (uint64_t)slot->key - 1;
        results[g].sum_amount = slot->sum_amount;
        results[g].sum_quantity = slot->sum_quantity;
        results[g].sum_score = slot->sum_score;
        results[g].count = slot->count;
        if (slot->count > 0)
            results[g].avg_score =
                slot->sum_score / (double)slot->count;
        else
            results[g].avg_score = 0.0;
    }

    return 0;
}

int
agg_hash_groupby_columns(const int32_t *keys, const int64_t *amounts,
                       const int64_t *quantities, const double *scores,
                       uint64_t num_tuples, uint64_t num_groups,
                       agg_group_result_t *results)
{
    agg_hash_table_t *ht;
    uint64_t i;

    if (!keys || !amounts || !quantities || !scores || !results)
        return -1;
    if (num_groups == 0)
        return -1;

    ht = agg_hash_create(num_groups);
    if (!ht)
        return -1;

    memset(results, 0, (size_t)num_groups * sizeof(*results));

    for (i = 0; i < num_tuples; i++) {
        int32_t key = keys[i];
        agg_hash_slot_t *slot;

        if (key < 1 || (uint64_t)key > num_groups) {
            agg_hash_destroy(ht);
            return -1;
        }

        slot = agg_hash_find(ht, key, 1);
        if (!slot) {
            agg_hash_destroy(ht);
            return -1;
        }

        agg_hash_update_slot(slot, amounts[i], quantities[i], scores[i]);
    }

    if (agg_hash_flush(ht, results) != 0) {
        agg_hash_destroy(ht);
        return -1;
    }

    agg_hash_destroy(ht);
    return 0;
}

int
agg_hash_aggregate(const agg_relation_t *relation,
                   agg_group_result_t *results)
{
    agg_hash_table_t *ht;
    uint64_t i;

    if (!relation || !relation->rows || !results)
        return -1;
    if (relation->num_groups == 0)
        return -1;

    ht = agg_hash_create(relation->num_groups);
    if (!ht)
        return -1;

    memset(results, 0,
           (size_t)relation->num_groups * sizeof(agg_group_result_t));

    for (i = 0; i < relation->num_tuples; i++) {
        const agg_row_t *row = &relation->rows[i];
        agg_hash_slot_t *slot;

        if (row->group_key < 1 ||
            (uint64_t)row->group_key > relation->num_groups) {
            agg_hash_destroy(ht);
            return -1;
        }

        slot = agg_hash_find(ht, row->group_key, 1);
        if (!slot) {
            agg_hash_destroy(ht);
            return -1;
        }

        agg_hash_update_slot(slot, row->amount, row->quantity, row->score);
    }

    if (agg_hash_flush(ht, results) != 0) {
        agg_hash_destroy(ht);
        return -1;
    }

    agg_hash_destroy(ht);
    return 0;
}

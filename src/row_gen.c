/**
 * @file row_gen.c
 */
#include "row_gen.h"

#include <string.h>

void
row_mvcc_init_committed(row_t *row)
{
    row->begin_ts = 0;
    row->end_ts = HTAP_TS_INFINITY;
    row->older = NULL;
    row->flags = 0;
    row->_mvcc_pad = 0;
}

void
row_mvcc_init_empty(row_t *row)
{
    row->begin_ts = HTAP_SLOT_EMPTY_TS;
    row->end_ts = 0;
    row->older = NULL;
    row->flags = 0;
    row->_mvcc_pad = 0;
}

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

static uint32_t
row_rand_u32(const dataset_params_t *params, unsigned field_tag,
             uint64_t row_index)
{
    uint32_t s = mix_seed(params->seed + (unsigned)row_index, field_tag);

    s = hash32(s ^ (uint32_t)row_index);
    s = hash32(s ^ (uint32_t)(row_index >> 32));
    return s;
}

int32_t
row_group_key(const dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_GROUP, row_index);
    return (int32_t)(1 + (r % (uint32_t)params->num_groups));
}

static int64_t
row_amount(const dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_AMOUNT, row_index);
    return (int64_t)(r % (uint32_t)params->amount_mod);
}

static int64_t
row_quantity(const dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_QUANTITY, row_index);
    return (int64_t)(r % (uint32_t)params->quantity_mod);
}

static double
row_score(const dataset_params_t *params, uint64_t row_index)
{
    uint32_t r = row_rand_u32(params, FIELD_SEED_SCORE, row_index);
    return (double)r / 4294967296.0;
}

static void
fill_payload(row_t *row, const dataset_params_t *params,
             uint64_t row_index)
{
    size_t off;

    for (off = 0; off < sizeof(row->payload); off++) {
        uint32_t r = row_rand_u32(params, FIELD_SEED_PAYLOAD,
                                  row_index * sizeof(row->payload) + off);
        row->payload[off] = (uint8_t)(r & 0xff);
    }
}

void
row_fill_measures(row_t *row, const dataset_params_t *params,
                      uint64_t row_index)
{
    row->amount = row_amount(params, row_index);
    row->quantity = row_quantity(params, row_index);
    row->score = row_score(params, row_index);
    fill_payload(row, params, row_index);
    row_mvcc_init_committed(row);
}

void
row_fill_for_insert(row_t *row, const dataset_params_t *params,
                        uint64_t gen_ix)
{
    row->group_key = row_group_key(params, gen_ix);
    row->_pad = 0;
    row->amount = row_amount(params, gen_ix);
    row->quantity = row_quantity(params, gen_ix);
    row->score = row_score(params, gen_ix);
    memset(row->payload, 0, sizeof(row->payload));
    row_mvcc_init_committed(row);
}

void
row_fill_uniform(row_t *row, const dataset_params_t *params,
                     uint64_t row_index)
{
    row->group_key = row_group_key(params, row_index);
    row->_pad = 0;
    row->amount = row_amount(params, row_index);
    row->quantity = row_quantity(params, row_index);
    row->score = row_score(params, row_index);
    fill_payload(row, params, row_index);
    row_mvcc_init_committed(row);
}

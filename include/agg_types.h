/**
 * @file agg_types.h
 * @brief Fixed heterogeneous row-store types for aggregation benchmarks.
 */
#ifndef HTAP_AGG_TYPES_H
#define HTAP_AGG_TYPES_H

#include <stddef.h>
#include <stdint.h>

/** Total row width in bytes (includes padding payload). */
#ifndef HTAP_AGG_ROW_BYTES
#define HTAP_AGG_ROW_BYTES 256
#endif

#define HTAP_AGG_NUM_MEASURE_COLS 3

/** Bytes used by group_key + measures (excludes payload). */
#define HTAP_AGG_KEY_MEASURE_BYTES 32

#if HTAP_AGG_ROW_BYTES < HTAP_AGG_KEY_MEASURE_BYTES
#error HTAP_AGG_ROW_BYTES must be >= HTAP_AGG_KEY_MEASURE_BYTES
#endif

#define HTAP_AGG_PAYLOAD_BYTES (HTAP_AGG_ROW_BYTES - HTAP_AGG_KEY_MEASURE_BYTES)

#ifdef __cplusplus
extern "C" {
#endif

typedef struct agg_row_t {
    int32_t group_key;
    uint32_t _pad;
    int64_t amount;
    int64_t quantity;
    double score;
    uint8_t payload[HTAP_AGG_PAYLOAD_BYTES];
} agg_row_t;

typedef struct agg_relation_t {
    agg_row_t *rows;
    uint64_t num_tuples;
    uint64_t num_groups;
} agg_relation_t;

typedef struct agg_group_result_t {
    int64_t sum_amount;
    int64_t sum_quantity;
    double sum_score;
    uint64_t count;
    double avg_score;
} agg_group_result_t;

#ifdef __cplusplus
}
#endif

#endif /* HTAP_AGG_TYPES_H */

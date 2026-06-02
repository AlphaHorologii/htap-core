/**
 * @file agg_generator.h
 * @brief Row-store aggregation benchmark data generator.
 */
#ifndef HTAP_AGG_GENERATOR_H
#define HTAP_AGG_GENERATOR_H

#include <stdint.h>

#include "agg_types.h"

#ifdef __cplusplus
extern "C" {
#endif

#ifndef HTAP_AGG_DEFAULT_AMOUNT_MOD
#define HTAP_AGG_DEFAULT_AMOUNT_MOD 1000000LL
#endif

#ifndef HTAP_AGG_DEFAULT_QUANTITY_MOD
#define HTAP_AGG_DEFAULT_QUANTITY_MOD 1000000LL
#endif

typedef struct agg_dataset_params_t {
    uint64_t num_tuples;
    uint64_t num_groups;
    double zipf_skew;
    unsigned seed;
    uint32_t nthreads;
    int64_t amount_mod;
    int64_t quantity_mod;
} agg_dataset_params_t;

int agg_validate_params(const agg_dataset_params_t *params);

int agg_create_dataset(agg_relation_t *relation,
                       const agg_dataset_params_t *params);

void agg_delete_relation(agg_relation_t *relation);

/**
 * Per-group SUM(amount), SUM(quantity), AVG(score).
 * @a results must point to at least relation->num_groups elements.
 */
int agg_reference_aggregate(const agg_relation_t *relation,
                            agg_group_result_t *results);

/** Fingerprint over reference aggregate state (includes per-group avg_score). */
int agg_compute_checksum(const agg_relation_t *relation, uint64_t *out);

/** Shared checksum over @a results[0..num_groups-1]. */
int agg_checksum_from_results(const agg_group_result_t *results,
                              uint64_t num_groups, uint64_t *out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_AGG_GENERATOR_H */

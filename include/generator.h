/**
 * @file generator.h
 * @brief Row-store aggregation benchmark data generator.
 */
#ifndef HTAP_GENERATOR_H
#define HTAP_GENERATOR_H

#include <stdint.h>

#include "types.h"

#ifdef __cplusplus
extern "C" {
#endif

#ifndef HTAP_DEFAULT_AMOUNT_MOD
#define HTAP_DEFAULT_AMOUNT_MOD 1000000LL
#endif

#ifndef HTAP_DEFAULT_QUANTITY_MOD
#define HTAP_DEFAULT_QUANTITY_MOD 1000000LL
#endif

typedef struct dataset_params_t {
    uint64_t num_tuples;
    uint64_t num_groups;
    /** mmap slot limit; 0 => num_tuples (no insert headroom). */
    uint64_t map_max;
    double zipf_skew;
    unsigned seed;
    uint32_t nthreads;
    int64_t amount_mod;
    int64_t quantity_mod;
} dataset_params_t;

int validate_params(const dataset_params_t *params);

/**
 * Legacy helper: num_tuples + ratio/min-slots bump. Not used by dataset_prepare_mmap;
 * benchmarks/tests should set dataset_params_t.map_max explicitly.
 */
uint64_t row_map_max_slots(uint64_t num_tuples);

int create_dataset(relation_t *relation,
                       const dataset_params_t *params);

/**
 * Bench: reserve row mmap and set relation metadata (no row fill).
 */
int dataset_prepare_mmap(relation_t *relation,
                             const dataset_params_t *params);

/** Bench: zipf keys + parallel_fill after dataset_prepare_mmap. */
int dataset_fill_rows(relation_t *relation,
                          const dataset_params_t *params);

void delete_relation(relation_t *relation);

/**
 * Per-group SUM(amount), SUM(quantity), AVG(score).
 * Uses visible MVCC snapshot when txn_state is set.
 */
int reference_aggregate(const relation_t *relation,
                            group_result_t *results);

/** Fingerprint over reference aggregate state (includes per-group avg_score). */
int compute_checksum(const relation_t *relation, uint64_t *out);

/** Shared checksum over @a results[0..num_groups-1]. */
int checksum_from_results(const group_result_t *results,
                              uint64_t num_groups, uint64_t *out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_GENERATOR_H */

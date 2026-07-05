/**
 * @file row_gen.h
 * @brief Deterministic row field generation (shared by generator and txn).
 */
#ifndef HTAP_ROW_GEN_H
#define HTAP_ROW_GEN_H

#include "types.h"
#include "generator.h"

#ifdef __cplusplus
extern "C" {
#endif

void row_fill_uniform(row_t *row, const dataset_params_t *params,
                          uint64_t row_index);

void row_fill_measures(row_t *row, const dataset_params_t *params,
                           uint64_t row_index);

/**
 * Insert path: group_key + measures from gen_ix (not row_id).
 * Payload zeroed; row_id is assigned by txn_insert_gen / txn_insert.
 */
void row_fill_for_insert(row_t *row, const dataset_params_t *params,
                             uint64_t gen_ix);

/** Bulk-loaded row: ts=0 committed snapshot, no older chain. */
void row_mvcc_init_committed(row_t *row);

/** Unused slot after table growth (before first insert into slot). */
void row_mvcc_init_empty(row_t *row);

int32_t row_group_key(const dataset_params_t *params,
                          uint64_t row_index);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_ROW_GEN_H */

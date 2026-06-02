/**
 * @file agg_arrow.h
 * @brief In-memory Arrow columnar representation and reference aggregation.
 */
#ifndef HTAP_AGG_ARROW_H
#define HTAP_AGG_ARROW_H

#include <stdint.h>

#include "agg_types.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct agg_arrow_table_t agg_arrow_table_t;

/** Convert all rows in @a rel into an Arrow RecordBatch (full materialization). */
int agg_arrow_from_relation(const agg_relation_t *rel, agg_arrow_table_t **out);

void agg_arrow_free(agg_arrow_table_t *table);

uint64_t agg_arrow_num_rows(const agg_arrow_table_t *table);

uint64_t agg_arrow_num_groups(const agg_arrow_table_t *table);

/**
 * Same semantics as agg_reference_aggregate: per-group SUM(amount),
 * SUM(quantity), AVG(score).
 */
int agg_arrow_reference_aggregate(const agg_arrow_table_t *table,
                                  agg_group_result_t *results);

/** Hash-table GROUP BY (same semantics as agg_hash_aggregate). */
int agg_arrow_hash_aggregate(const agg_arrow_table_t *table,
                             agg_group_result_t *results);

/** Checksum fingerprint (same definition as agg_compute_checksum on row store). */
int agg_arrow_compute_checksum(const agg_arrow_table_t *table, uint64_t *out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_AGG_ARROW_H */

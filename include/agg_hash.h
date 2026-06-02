/**
 * @file agg_hash.h
 * @brief Open-addressing hash GROUP BY for aggregation benchmarks.
 */
#ifndef HTAP_AGG_HASH_H
#define HTAP_AGG_HASH_H

#include "agg_types.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * GROUP BY via hash probe: SUM(amount), SUM(quantity), AVG(score).
 * Scans full wide rows (payload occupies cache lines but is not used).
 */
int agg_hash_aggregate(const agg_relation_t *relation,
                       agg_group_result_t *results);

/** GROUP BY on column buffers (Arrow path). */
int agg_hash_groupby_columns(const int32_t *keys, const int64_t *amounts,
                             const int64_t *quantities, const double *scores,
                             uint64_t num_tuples, uint64_t num_groups,
                             agg_group_result_t *results);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_AGG_HASH_H */

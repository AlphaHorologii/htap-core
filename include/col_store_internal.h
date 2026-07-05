/**
 * @file col_store_internal.h
 * @brief Internal column-store APIs for engine/tests.
 */
#ifndef HTAP_COL_STORE_INTERNAL_H
#define HTAP_COL_STORE_INTERNAL_H

#include "col_store.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Materialize prefix [0, seed_row_id_bound) delta into column arrays.
 * Internal API: not part of public read contract.
 */
int col_store_merge(relation_t *rel, col_merge_stats_t *stats_out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_COL_STORE_INTERNAL_H */

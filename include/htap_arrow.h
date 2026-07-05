/**
 * @file htap_arrow.h
 * @brief Arrow columnar materialization for AP perf baselines.
 *
 * Compares row-store GROUP BY against a **static columnar** layout (Arrow
 * RecordBatch + column scans). Benchmark / correctness harness only — not
 * col_store and not part of the MVCC read path.
 *
 * arrow_from_relation requires a bulk-loaded relation with no txn_state; it
 * scans dense rows[] only. Use txn_aggregate / col_aggregate for SI workloads.
 */
#ifndef HTAP_ARROW_H
#define HTAP_ARROW_H

#include <stdint.h>

#include "types.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct arrow_table_t arrow_table_t;

/**
 * Materialize rows[] into an Arrow RecordBatch (static bulk-load baseline).
 * Returns -1 if rel is NULL, has txn_state, or num_tuples == 0.
 */
int arrow_from_relation(const relation_t *rel, arrow_table_t **out);

void arrow_free(arrow_table_t *table);

uint64_t arrow_num_rows(const arrow_table_t *table);

uint64_t arrow_num_groups(const arrow_table_t *table);

/**
 * GROUP BY on materialized Arrow columns (direct index by group_key).
 * Same algorithm as txn_aggregate / reference_aggregate on dense data.
 */
int arrow_aggregate(const arrow_table_t *table, group_result_t *results);

/** Checksum over arrow_aggregate (harness fingerprint). */
int arrow_compute_checksum(const arrow_table_t *table, uint64_t *out);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_ARROW_H */

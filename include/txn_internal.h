/**
 * @file txn_internal.h
 * @brief MVCC internals for col_store merge/overlay (not a client SI API).
 *
 * Callers must pin read_ts via an active txn or col merge pin before relying
 * on version chains at arbitrary timestamps.
 */
#ifndef HTAP_TXN_INTERNAL_H
#define HTAP_TXN_INTERNAL_H

#include <stddef.h>
#include <stdint.h>

#include "types.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Walk MVCC chain at read_ts (no write_set overlay).
 * Used by col_store seed/merge/overlay only.
 */
int relation_read_at_ts(const relation_t *relation, uint64_t row_id,
                        uint64_t read_ts, row_t *out);

/** Active txn count; caller must hold relation_txn_lock. */
size_t relation_active_txn_count_locked(const relation_t *relation);

/** Minimum read_ts among active txns; caller must hold relation_txn_lock. */
uint64_t relation_min_read_ts_locked(const relation_t *relation);

/**
 * Advance commit clock to target_latest_ts without writes or col_delta.
 * Live row heads get begin_ts = target_latest_ts (no version history).
 */
int relation_bootstrap_timestamps(relation_t *relation,
                                  uint64_t target_latest_ts);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_TXN_INTERNAL_H */

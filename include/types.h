/**
 * @file types.h
 * @brief Fixed heterogeneous row-store types for aggregation benchmarks.
 */
#ifndef HTAP_TYPES_H
#define HTAP_TYPES_H

#include <stddef.h>
#include <stdatomic.h>
#include <stdint.h>

/** Total row width in bytes (includes padding payload). */
#ifndef HTAP_ROW_BYTES
#define HTAP_ROW_BYTES 256
#endif

#define HTAP_NUM_MEASURE_COLS 3

/** Bytes used by group_key + measures (excludes payload). */
#define HTAP_KEY_MEASURE_BYTES 32

/** MVCC fields embedded at end of each row (begin/end ts, older chain, flags). */
#define HTAP_MVCC_BYTES 32

#if HTAP_ROW_BYTES < HTAP_KEY_MEASURE_BYTES + HTAP_MVCC_BYTES
#error HTAP_ROW_BYTES must fit key/measures + MVCC trailer
#endif

#define HTAP_PAYLOAD_BYTES \
    (HTAP_ROW_BYTES - HTAP_KEY_MEASURE_BYTES - HTAP_MVCC_BYTES)

/** Open end timestamp for the current head version. */
#define HTAP_TS_INFINITY UINT64_MAX

/** begin_ts value for an unallocated row slot (after capacity growth). */
#define HTAP_SLOT_EMPTY_TS UINT64_MAX

/** Head row is a delete tombstone at latest snapshot. */
#define HTAP_ROW_F_DELETED 1u

/**
 * mmap VA slot limit for row_id in [0, map_max). Set by dataset_params_t.map_max
 * at setup time (0 => num_tuples only). Inserts grow committed capacity via
 * mprotect up to map_max; then TXN_NO_MEM.
 */
#ifndef HTAP_ROW_MAP_MAX_RATIO
#define HTAP_ROW_MAP_MAX_RATIO 3
#endif

#ifndef HTAP_ROW_MAP_MIN_SLOTS
#define HTAP_ROW_MAP_MIN_SLOTS 4096u
#endif

struct hist_t;

#ifdef __cplusplus
extern "C" {
#endif

typedef struct row_t {
    int32_t group_key;
    uint32_t _pad;
    int64_t amount;
    int64_t quantity;
    double score;
    uint8_t payload[HTAP_PAYLOAD_BYTES];
    uint64_t begin_ts;
    uint64_t end_ts;
    struct hist_t *older;
    uint32_t flags;
    uint32_t _mvcc_pad;
} row_t;

typedef struct relation_t {
    row_t *rows;
    /** Live row count (non-deleted visible rows at latest snapshot). */
    uint64_t num_tuples;
    uint64_t num_groups;
    /** Committed row slots (row_id in [0, capacity)). */
    uint64_t capacity;
    /** Hard slot limit (mmap VA); writes rejected at map_max (noeviction). */
    uint64_t map_max;
    /** mmap region size in bytes (map_max * sizeof(row_t)). */
    size_t map_bytes;
    /** Next row_id for insert (atomic: lockless scan bound vs alloc under mutex). */
    _Atomic uint64_t next_row_id;
    /** Opaque txn_state_t when transactional; NULL for bulk-only. */
    void *txn_state;
    /** Opaque col_store_t (SoA column buffers). */
    void *col_store;
    /** Opaque col_delta_t (commit delta log). */
    void *col_delta;
} relation_t;

typedef struct group_result_t {
    int64_t sum_amount;
    int64_t sum_quantity;
    double sum_score;
    uint64_t count;
    double avg_score;
} group_result_t;

#ifdef __cplusplus
}
#endif

#endif /* HTAP_TYPES_H */

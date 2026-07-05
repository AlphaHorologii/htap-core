/**
 * @file txn.h
 * @brief In-memory MVCC transactions (SI) on relation_t.
 */
#ifndef HTAP_TXN_H
#define HTAP_TXN_H

#include <stdint.h>

#include "types.h"
#include "generator.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum txn_err_t {
    TXN_OK = 0,
    TXN_ERR = -1,
    TXN_NOT_FOUND = -2,
    TXN_CONFLICT = -3,
    TXN_ABORTED = -4,
    TXN_INVALID = -5,
    /** Row store at map_max; write rejected (Redis noeviction semantics). */
    TXN_NO_MEM = -6
} txn_err_t;

typedef enum write_op_t {
    WRITE_OP_INSERT = 1,
    WRITE_OP_UPDATE = 2,
    WRITE_OP_DELETE = 3
} write_op_t;

/** Why a workload txn rolled back (op-time abort or commit failure). */
typedef enum txn_abort_reason_t {
    TXN_ABORT_NONE = 0,
    /** Update/delete: no live row after key pick; insert read miss. */
    TXN_ABORT_NOT_FOUND,
    /** Insert rejected at map_max (noeviction). */
    TXN_ABORT_NO_MEM,
    /** Other op-time engine error (OOM, validate, etc.). */
    TXN_ABORT_ERR,
    /** txn_commit failed (SI write-write conflict, slot race, etc.). */
    TXN_ABORT_COMMIT
} txn_abort_reason_t;

typedef struct txn_t txn_t;

/** Workload mix / row generation; independent of how many clients run it. */
typedef struct txn_workload_params_t {
    uint64_t txn_count;
    double mix_insert;
    double mix_update;
    double mix_delete;
    uint32_t txn_ops_min;
    uint32_t txn_ops_max;
    double zipf_skew;
    unsigned seed;
    dataset_params_t row_gen;
} txn_workload_params_t;

typedef struct txn_workload_stats_t {
    uint64_t committed_txns;
    uint64_t aborted_txns;
    uint64_t committed_ops;
    uint64_t versions_reclaimed;
    uint64_t abort_not_found;
    uint64_t abort_no_mem;
    uint64_t abort_err;
    uint64_t abort_commit;
} txn_workload_stats_t;

typedef struct txn_workload_result_t {
    int committed;
    uint32_t nops;
    txn_abort_reason_t abort_reason;
    txn_err_t abort_rc;
    write_op_t abort_op;
    uint32_t abort_op_idx;
} txn_workload_result_t;

/**
 * Per-client session state (deleted bitmap, zipf cache, etc.).
 * Safe to use from one thread only; not shared across clients.
 */
typedef struct txn_workload_ctx_t txn_workload_ctx_t;

void txn_workload_ctx_init(txn_workload_ctx_t *ctx);
void txn_workload_ctx_fini(txn_workload_ctx_t *ctx);

/** Heap allocation for opaque ctx (bench / external client threads). */
txn_workload_ctx_t *txn_workload_ctx_alloc(void);
void txn_workload_ctx_free(txn_workload_ctx_t *ctx);

const char *txn_abort_reason_name(txn_abort_reason_t reason);
const char *txn_err_name(txn_err_t err);
const char *write_op_name(write_op_t op);

/** Print per-reason abort totals when aborted_txns > 0. */
void txn_workload_print_abort_summary(const txn_workload_stats_t *stats);

/**
 * Execute one logical transaction identified by txn_id (deterministic ops).
 * Does not assume any thread partitioning of txn_id space.
 */
int txn_run_workload_txn(relation_t *relation,
                             const txn_workload_params_t *params,
                             uint64_t txn_id,
                             txn_workload_ctx_t *ctx,
                             txn_workload_result_t *result);

/** Build MVCC chains from rows[] after bulk load. */
int relation_init_txn(relation_t *relation,
                          const dataset_params_t *params);

/**
 * Same as relation_init_txn; optional outputs are elapsed seconds per phase.
 * txn_attach_sec: txn_state + col_store/col_delta create.
 * col_seed_sec: col_store_seed only.
 */
int relation_init_txn_phased(relation_t *relation,
                                 const dataset_params_t *params,
                                 double *txn_attach_sec,
                                 double *col_seed_sec);

void relation_fini_txn(relation_t *relation);

/** Full-table GC (reserved; not invoked by txn engine or workload paths). */
int txn_gc(relation_t *relation);

txn_t *txn_begin(relation_t *relation);

/**
 * Re-register an idle txn (after commit/abort) for a new snapshot.
 * Reuses write_set storage; caller must not use txn_reopen on an active txn.
 */
int txn_reopen(txn_t *txn, relation_t *relation);

int txn_commit(txn_t *txn);
void txn_abort(txn_t *txn);

/** Return txn to the per-thread pool (or free if pool is full). */
void txn_free(txn_t *txn);

int txn_insert(txn_t *txn, const row_t *row);

/**
 * Allocate dense row_id (next_row_id++), fill row from gen_ix, enqueue insert.
 * gen_ix is only a deterministic seed for group/measures, not the primary key.
 * @param out_row_id optional; receives assigned row_id on success.
 */
int txn_insert_gen(txn_t *txn, const dataset_params_t *params,
                   uint64_t gen_ix, uint64_t *out_row_id);

int txn_update(txn_t *txn, uint64_t row_id, const row_t *row);
int txn_delete(txn_t *txn, uint64_t row_id);

/**
 * Read visible row at txn snapshot (write_set overlay).
 * @return TXN_OK, TXN_NOT_FOUND, or error.
 */
int txn_read(txn_t *txn, uint64_t row_id, row_t *out);

/**
 * GROUP BY over rows visible at txn snapshot (SI: txn->read_ts, GC pin).
 * @return 0 on success, -1 on error.
 */
int txn_aggregate(txn_t *txn, group_result_t *results);

/**
 * Run params->txn_count transactions using n_clients worker threads.
 * n_clients is an execution knob only; the txn engine sees unrelated requests.
 */
int run_txn_workload(relation_t *relation,
                         const txn_workload_params_t *params,
                         uint32_t n_clients,
                         txn_workload_stats_t *stats);

/**
 * GROUP BY over rows visible at latest committed snapshot.
 * One-shot wrapper: txn_begin → txn_aggregate → txn_abort.
 */
int aggregate_visible(const relation_t *relation,
                          group_result_t *results);

/**
 * True if row_id is visible (non-tombstone) at latest SI snapshot.
 * One-shot: txn_begin → txn_read → txn_abort.
 */
int relation_row_live(const relation_t *relation, uint64_t row_id);

/** Latest committed timestamp (next_commit_ts - 1). */
uint64_t relation_latest_committed_ts(const relation_t *relation);

/** Snapshot read_ts of an active txn (0 if inactive). */
uint64_t txn_read_ts(const txn_t *txn);

/** Lock relation txn mutex (for col_store_merge snapshot phases). */
void relation_txn_lock(relation_t *relation);

/** Unlock relation txn mutex. */
void relation_txn_unlock(relation_t *relation);

/** Latest committed ts; caller must hold relation_txn_lock. */
uint64_t relation_latest_committed_ts_locked(const relation_t *relation);

/** Pin merge_ts so GC retains versions visible at merge_ts during col merge. */
void relation_col_merge_pin_set(relation_t *relation, uint64_t merge_ts);

/** Clear col merge GC pin; caller must hold relation_txn_lock. */
void relation_col_merge_pin_clear(relation_t *relation);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_TXN_H */

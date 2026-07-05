/**
 * @file col_store.c
 * @brief SoA column buffers: seed, merge; dirty rows via col_delta overlay.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "col_store.h"

#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#include "htap_core.h"
#include "txn_internal.h"

struct col_store_t {
    _Atomic uint64_t col_base_ts;
    _Atomic uint64_t seed_row_id_bound;

    int32_t *group_key;
    int64_t *amount;
    int64_t *quantity;
    double *score;

    size_t group_key_map_bytes;
    size_t amount_map_bytes;
    size_t quantity_map_bytes;
    size_t score_map_bytes;

    uint64_t reserved_slots;
    uint64_t committed_slots;

    uint64_t merge_count;
    _Atomic uint64_t merge_seq;

    /*
     * Scratch "row already folded" bitmap reused across merges. Kept
     * all-zero between merges (each merge resets exactly the entries it set
     * via the snapshot), so it avoids an O(seed_bound) calloc per merge.
     */
    uint8_t *merge_seen;
    uint64_t merge_seen_cap;
};

/*
 * Return a zeroed [0, need) scratch bitmap for merge row dedup, growing the
 * persistent buffer as needed. The buffer is all-zero on entry (invariant
 * maintained by col_merge_seen_reset), so growth only has to zero the new
 * tail. Only one merge runs at a time (merge_seq gate), so no locking here.
 */
static uint8_t *
col_merge_seen_acquire(col_store_t *col, uint64_t need)
{
    uint8_t *nb;

    if (need == 0)
        return col->merge_seen;
    if (need <= col->merge_seen_cap)
        return col->merge_seen;

    nb = (uint8_t *)realloc(col->merge_seen, (size_t)need);
    if (!nb)
        return NULL;
    memset(nb + col->merge_seen_cap, 0,
           (size_t)(need - col->merge_seen_cap));
    col->merge_seen = nb;
    col->merge_seen_cap = need;
    return nb;
}

/* Restore the scratch bitmap to all-zero, touching only the rows we set. */
static void
col_merge_seen_reset(col_store_t *col, const col_delta_entry_t *snap,
                     size_t snap_n, uint64_t bound)
{
    size_t i;

    if (!col->merge_seen || !snap)
        return;
    for (i = 0; i < snap_n; i++) {
        uint64_t rid = snap[i].row_id;

        if (rid < bound)
            col->merge_seen[rid] = 0;
    }
}

/*
 * Fold the delta as far forward as is visibility-safe in a single merge.
 *
 * `upper` is min_read_ts when readers are active (the minimum snapshot any
 * live reader can observe) or the latest committed ts when quiescent. Folding
 * every commit through `upper` is safe: no active reader has read_ts < upper,
 * and any row changed after `upper` keeps a delta entry (commit_ts > upper) so
 * it is still served from the overlay. Draining fully -- rather than one
 * commit segment per call -- keeps the delta small after each merge so the
 * commit-path throttle can space merges far apart instead of firing on nearly
 * every commit.
 */
static uint64_t
pick_segment_end_ts(const col_delta_entry_t *snap, size_t snap_n,
                    uint64_t col_base_ts, uint64_t upper)
{
    (void)snap;
    (void)snap_n;

    if (upper <= col_base_ts)
        return col_base_ts;
    return upper;
}

int col_aggregate_txn(const relation_t *rel, txn_t *txn,
                      group_result_t *results);

static col_store_t *
col_of(const relation_t *rel)
{
    return (col_store_t *)rel->col_store;
}

static uint64_t
col_bound_load(const col_store_t *col)
{
    if (!col)
        return 0;
    return atomic_load_explicit(&col->seed_row_id_bound, memory_order_acquire);
}

static int
col_merge_busy_locked(const col_store_t *col)
{
    uint64_t seq;

    if (!col)
        return 0;
    seq = atomic_load_explicit(&col->merge_seq, memory_order_acquire);
    return (seq & 1u) != 0;
}

int
col_merge_busy(const relation_t *rel)
{
    const col_store_t *col = col_of(rel);

    return col_merge_busy_locked(col);
}

static void
col_merge_begin(col_store_t *col)
{
    atomic_fetch_add_explicit(&col->merge_seq, 1, memory_order_release);
}

static void
col_merge_end(col_store_t *col)
{
    uint64_t seq;

    seq = atomic_load_explicit(&col->merge_seq, memory_order_relaxed);
    if (seq & 1u)
        atomic_fetch_add_explicit(&col->merge_seq, 1, memory_order_release);
}

static uint64_t
col_merge_seq_load(const col_store_t *col)
{
    return atomic_load_explicit(&col->merge_seq, memory_order_acquire);
}

static void *
col_column_mmap(size_t elem_size, uint64_t max_slots, size_t *map_bytes_out)
{
    size_t map_bytes;
    void *p;

    if (!map_bytes_out)
        return MAP_FAILED;

    if (max_slots == 0) {
        *map_bytes_out = 0;
        return NULL;
    }
    if (max_slots > (uint64_t)(SIZE_MAX / elem_size))
        return MAP_FAILED;

    map_bytes = (size_t)max_slots * elem_size;
    p = mmap(NULL, map_bytes, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED)
        return MAP_FAILED;

    *map_bytes_out = map_bytes;
    return p;
}

static void
col_unmap_columns(col_store_t *col)
{
    if (!col)
        return;

    if (col->group_key && col->group_key_map_bytes > 0)
        munmap(col->group_key, col->group_key_map_bytes);
    if (col->amount && col->amount_map_bytes > 0)
        munmap(col->amount, col->amount_map_bytes);
    if (col->quantity && col->quantity_map_bytes > 0)
        munmap(col->quantity, col->quantity_map_bytes);
    if (col->score && col->score_map_bytes > 0)
        munmap(col->score, col->score_map_bytes);

    col->group_key = NULL;
    col->amount = NULL;
    col->quantity = NULL;
    col->score = NULL;
    col->group_key_map_bytes = 0;
    col->amount_map_bytes = 0;
    col->quantity_map_bytes = 0;
    col->score_map_bytes = 0;
    col->reserved_slots = 0;
    col->committed_slots = 0;
}

static int
col_reserve(col_store_t *col, uint64_t map_max)
{
    if (!col)
        return -1;
    if (col->group_key)
        return 0;
    if (map_max == 0)
        return 0;

    col->group_key = (int32_t *)col_column_mmap(sizeof(int32_t), map_max,
                                                &col->group_key_map_bytes);
    col->amount = (int64_t *)col_column_mmap(sizeof(int64_t), map_max,
                                             &col->amount_map_bytes);
    col->quantity = (int64_t *)col_column_mmap(sizeof(int64_t), map_max,
                                               &col->quantity_map_bytes);
    col->score = (double *)col_column_mmap(sizeof(double), map_max,
                                           &col->score_map_bytes);

    if (col->group_key == MAP_FAILED || col->amount == MAP_FAILED ||
        col->quantity == MAP_FAILED || col->score == MAP_FAILED ||
        !col->group_key || !col->amount || !col->quantity || !col->score) {
        col_unmap_columns(col);
        return -1;
    }

    col->reserved_slots = map_max;
    col->committed_slots = 0;
    return 0;
}

static int
col_mprotect_column(void *base, size_t map_bytes, uint64_t new_slots,
                    size_t elem_size)
{
    size_t new_bytes;

    if (!base || new_slots == 0)
        return 0;

    new_bytes = (size_t)new_slots * elem_size;
    if (new_bytes > map_bytes)
        return -1;
    if (mprotect(base, new_bytes, PROT_READ | PROT_WRITE) != 0)
        return -1;
    return 0;
}

static int
col_commit_to(col_store_t *col, uint64_t new_bound)
{
    if (!col)
        return -1;
    if (new_bound <= col->committed_slots)
        return 0;
    if (new_bound > col->reserved_slots)
        return -1;

    if (col_mprotect_column(col->group_key, col->group_key_map_bytes,
                            new_bound, sizeof(int32_t)) != 0)
        return -1;
    if (col_mprotect_column(col->amount, col->amount_map_bytes, new_bound,
                            sizeof(int64_t)) != 0)
        return -1;
    if (col_mprotect_column(col->quantity, col->quantity_map_bytes, new_bound,
                            sizeof(int64_t)) != 0)
        return -1;
    if (col_mprotect_column(col->score, col->score_map_bytes, new_bound,
                           sizeof(double)) != 0)
        return -1;

    col->committed_slots = new_bound;
    return 0;
}

col_store_t *
col_store_create(void)
{
    return (col_store_t *)calloc(1, sizeof(col_store_t));
}

void
col_store_destroy(col_store_t *col)
{
    if (!col)
        return;
    col_unmap_columns(col);
    free(col->merge_seen);
    free(col);
}

void
col_store_attach(relation_t *rel, col_store_t *col)
{
    if (rel)
        rel->col_store = col;
}

const col_store_t *
col_store_get(const relation_t *rel)
{
    if (!rel)
        return NULL;
    return col_of(rel);
}

uint64_t
col_store_seed_bound(const relation_t *rel)
{
    const col_store_t *col = col_store_get(rel);

    return col_bound_load(col);
}

uint64_t
col_store_base_ts(const relation_t *rel)
{
    const col_store_t *col = col_store_get(rel);

    if (!col)
        return 0;
    return atomic_load_explicit(&col->col_base_ts, memory_order_acquire);
}

int
col_store_agg_arrays(const relation_t *rel, const int32_t **keys_out,
                     const int64_t **amounts_out, uint64_t *num_rows_out)
{
    const col_store_t *col;
    uint64_t bound;

    if (!rel || !keys_out || !amounts_out || !num_rows_out)
        return COL_ERR;

    if (col_merge_busy(rel))
        return COL_ERR_MERGE_BUSY;

    col = col_of(rel);
    if (!col || !col->group_key || !col->amount)
        return COL_ERR;

    bound = col_bound_load(col);
    *keys_out = col->group_key;
    *amounts_out = col->amount;
    *num_rows_out = bound;
    return COL_OK;
}

int
col_store_read_buffer(const relation_t *rel, uint64_t row_id, row_t *out)
{
    const col_store_t *col;
    uint64_t bound;

    if (!rel || !out)
        return COL_ERR;

    if (col_merge_busy(rel))
        return COL_ERR_MERGE_BUSY;

    col = col_of(rel);
    bound = col_bound_load(col);
    if (!col || !col->group_key || row_id >= bound)
        return COL_ERR;

    out->group_key = col->group_key[row_id];
    out->amount = col->amount[row_id];
    out->quantity = col->quantity[row_id];
    out->score = col->score[row_id];
    return COL_OK;
}

static int
col_store_patch_row_n(col_store_t *col, uint64_t row_id, const row_t *row,
                      uint64_t limit)
{
    if (!col || !row || row_id >= limit)
        return -1;

    col->group_key[row_id] = row->group_key;
    col->amount[row_id] = row->amount;
    col->quantity[row_id] = row->quantity;
    col->score[row_id] = row->score;
    return 0;
}

int
col_store_patch_row(col_store_t *col, uint64_t row_id, const row_t *row)
{
    return col_store_patch_row_n(col, row_id, row, col_bound_load(col));
}

static int
col_store_tombstone_row_n(col_store_t *col, uint64_t row_id, uint64_t limit)
{
    if (!col || row_id >= limit)
        return -1;

    col->group_key[row_id] = 0;
    col->amount[row_id] = 0;
    col->quantity[row_id] = 0;
    col->score[row_id] = 0.0;
    return 0;
}

int
col_store_seed(relation_t *rel, uint64_t read_ts)
{
    col_store_t *col;
    uint64_t bound;
    uint64_t map_max;
    uint64_t rid;

    if (!rel || !rel->txn_state)
        return -1;

    bound = relation_next_row_id_load(rel);
    map_max = rel->map_max;
    if (!rel->col_store) {
        col = col_store_create();
        if (!col)
            return -1;
        col_store_attach(rel, col);
    } else {
        col = col_of(rel);
    }

    if (!col->group_key) {
        if (col_reserve(col, map_max) != 0)
            return -1;
    }

    if (col_commit_to(col, bound) != 0)
        return -1;

    for (rid = 0; rid < bound; rid++) {
        row_t row;

        if (relation_read_at_ts(rel, rid, read_ts, &row) != 0) {
            col->group_key[rid] = 0;
            col->amount[rid] = 0;
            col->quantity[rid] = 0;
            col->score[rid] = 0.0;
            continue;
        }
        if (col_store_patch_row_n(col, rid, &row, bound) != 0)
            return -1;
    }

    atomic_store_explicit(&col->col_base_ts, read_ts, memory_order_release);
    atomic_store_explicit(&col->seed_row_id_bound, bound, memory_order_release);
    return 0;
}

int
col_store_on_commit(relation_t *rel,
                    const col_write_entry_t *entries, size_t n,
                    uint64_t commit_ts)
{
    (void)rel;
    (void)entries;
    (void)n;
    (void)commit_ts;
    return 0;
}

int
col_row_stable(const relation_t *rel, uint64_t row_id)
{
    const col_store_t *col;
    uint64_t bound;

    if (!rel)
        return 0;

    if (col_merge_busy(rel))
        return 0;

    col = col_of(rel);
    bound = col_bound_load(col);
    if (!col || !col->group_key || row_id >= bound)
        return 0;
    if (col_delta_contains(rel, row_id))
        return 0;
    return col->group_key[row_id] >= 1;
}

static write_op_t
snap_latest_op_at_ts(const col_delta_entry_t *snap, size_t snap_n,
                     uint64_t row_id, uint64_t segment_end_ts)
{
    size_t i;

    for (i = snap_n; i > 0; i--) {
        const col_delta_entry_t *e = &snap[i - 1];

        if (e->row_id == row_id && e->commit_ts <= segment_end_ts)
            return e->op;
    }
    return 0;
}

static uint64_t
snap_insert_ts_at(const col_delta_entry_t *snap, size_t snap_n,
                  uint64_t row_id, uint64_t segment_end_ts)
{
    size_t i;

    for (i = 0; i < snap_n; i++) {
        if (snap[i].row_id == row_id && snap[i].op == WRITE_OP_INSERT &&
            snap[i].commit_ts <= segment_end_ts)
            return snap[i].commit_ts;
    }
    return 0;
}

static uint64_t
compute_new_bound(const col_delta_entry_t *snap, size_t snap_n,
                  uint64_t old_bound, uint64_t next_row_id,
                  uint64_t segment_end_ts)
{
    uint64_t rid;
    uint64_t new_bound = old_bound;

    for (rid = old_bound; rid < next_row_id; rid++) {
        if (snap_insert_ts_at(snap, snap_n, rid, segment_end_ts) == 0)
            break;
        new_bound = rid + 1;
    }
    return new_bound;
}

static void
mark_snap_row_merged(uint8_t *entry_merged, const col_delta_entry_t *snap,
                     size_t snap_n, uint64_t merge_bound, uint64_t row_id,
                     uint64_t segment_end_ts)
{
    size_t i;

    for (i = 0; i < snap_n; i++) {
        if (snap[i].row_id == row_id && snap[i].row_id < merge_bound &&
            snap[i].commit_ts <= segment_end_ts)
            entry_merged[i] = 1;
    }
}

static void
col_merge_cleanup(relation_t *rel, col_store_t *col)
{
    relation_txn_lock(rel);
    relation_col_merge_pin_clear(rel);
    col_merge_end(col);
    relation_txn_unlock(rel);
}

static int
row_same_projection(const row_t *a, const row_t *b)
{
    return a->group_key == b->group_key && a->amount == b->amount &&
           a->quantity == b->quantity && a->score == b->score;
}

/*
 * True when folding delta through segment_end_ts would change what
 * min_read_ts still sees. Segmented merge caps segment_end_ts at min_read_ts
 * when readers are active, so this is a belt-and-suspenders check.
 */
static int
merge_visibility_safe(const relation_t *rel, const col_delta_entry_t *snap,
                      size_t snap_n, uint64_t merge_bound, uint64_t min_read_ts,
                      uint64_t segment_end_ts)
{
    uint8_t *seen;
    size_t i;
    int safe = 1;

    if (!rel || !snap || snap_n == 0 || merge_bound == 0 || min_read_ts == 0)
        return 1;
    if (segment_end_ts <= min_read_ts)
        return 1;

    seen = (uint8_t *)calloc((size_t)merge_bound, 1);
    if (!seen)
        return 0;

    for (i = snap_n; i > 0; i--) {
        uint64_t rid = snap[i - 1].row_id;
        row_t old_row;
        row_t new_row;
        int old_ok;
        int new_ok;

        if (snap[i - 1].commit_ts > segment_end_ts)
            continue;
        if (rid >= merge_bound || seen[rid])
            continue;
        seen[rid] = 1;

        old_ok = (relation_read_at_ts(rel, rid, min_read_ts, &old_row) == 0);
        new_ok =
            (relation_read_at_ts(rel, rid, segment_end_ts, &new_row) == 0);
        if (old_ok != new_ok) {
            safe = 0;
            break;
        }
        if (old_ok && !row_same_projection(&old_row, &new_row)) {
            safe = 0;
            break;
        }
    }

    free(seen);
    return safe;
}

int
col_store_merge(relation_t *rel, col_merge_stats_t *stats_out)
{
    col_store_t *col;
    col_delta_entry_t *snap;
    size_t snap_n;
    uint64_t latest_ts;
    uint64_t segment_end_ts;
    uint64_t col_base_ts;
    uint64_t old_bound;
    uint64_t new_bound;
    uint64_t next_row_id;
    uint64_t min_read_ts = 0;
    size_t active_n = 0;
    uint8_t *entry_merged;
    uint8_t *seen;
    size_t i;
    int rv;

    if (!rel || !rel->txn_state || !rel->col_delta)
        return COL_ERR;

    col = col_of(rel);
    if (!col || !col->group_key)
        return COL_ERR;

    snap = NULL;
    snap_n = 0;
    entry_merged = NULL;
    seen = NULL;
    rv = 0;

    relation_txn_lock(rel);
    /*
     * Acquire the merge slot under the txn lock so the busy check and the
     * merge_seq bump are atomic together. A lock-free pre-check here would be
     * a TOCTOU: two callers could both observe "not busy" and then both bump
     * merge_seq (odd->even), running concurrent patch loops that corrupt the
     * column buffers while readers see an even seq.
     */
    if (col_merge_busy_locked(col)) {
        relation_txn_unlock(rel);
        return COL_ERR;
    }
    col_merge_begin(col);
    latest_ts = relation_latest_committed_ts_locked(rel);
    active_n = relation_active_txn_count_locked(rel);
    min_read_ts = relation_min_read_ts_locked(rel);
    col_base_ts = atomic_load_explicit(&col->col_base_ts, memory_order_relaxed);
    old_bound = col_bound_load(col);
    rv = col_delta_snapshot_copy(rel, &snap, &snap_n);
    if (rv != 0) {
        col_merge_end(col);
        relation_txn_unlock(rel);
        return COL_ERR;
    }
    relation_txn_unlock(rel);

    if (snap_n == 0) {
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_OK;
    }

    segment_end_ts = pick_segment_end_ts(
        snap, snap_n, col_base_ts,
        active_n > 0 ? min_read_ts : latest_ts);
    if (segment_end_ts <= col_base_ts) {
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_OK;
    }

    next_row_id = relation_next_row_id_load(rel);
    new_bound = compute_new_bound(snap, snap_n, old_bound, next_row_id,
                                  segment_end_ts);

    relation_txn_lock(rel);
    relation_col_merge_pin_set(rel, segment_end_ts);
    relation_txn_unlock(rel);

    if (stats_out)
        memset(stats_out, 0, sizeof(*stats_out));

    entry_merged = (uint8_t *)calloc(snap_n, 1);
    if (!entry_merged) {
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_ERR;
    }

    if (new_bound > 0) {
        seen = col_merge_seen_acquire(col, new_bound);
        if (!seen) {
            free(entry_merged);
            free(snap);
            col_merge_cleanup(rel, col);
            return COL_ERR;
        }
    }

    if (col_commit_to(col, new_bound) != 0) {
        col_merge_seen_reset(col, snap, snap_n, new_bound);
        free(entry_merged);
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_ERR;
    }

    if (active_n > 0 &&
        !merge_visibility_safe(rel, snap, snap_n, new_bound, min_read_ts,
                               segment_end_ts)) {
        col_merge_seen_reset(col, snap, snap_n, new_bound);
        free(entry_merged);
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_ERR_VISIBLE_CONFLICT;
    }

    for (i = snap_n; i > 0; i--) {
        uint64_t rid = snap[i - 1].row_id;
        write_op_t op;
        row_t row;

        if (snap[i - 1].commit_ts > segment_end_ts)
            continue;
        if (rid >= old_bound || seen[rid])
            continue;
        seen[rid] = 1;

        if (getenv("HTAP_MERGE_PAUSE"))
            sleep(1);

        op = snap_latest_op_at_ts(snap, snap_n, rid, segment_end_ts);
        if (op == WRITE_OP_DELETE) {
            if (col_store_tombstone_row_n(col, rid, new_bound) != 0) {
                rv = COL_ERR;
                break;
            }
            if (stats_out)
                stats_out->rows_deleted++;
            mark_snap_row_merged(entry_merged, snap, snap_n, new_bound, rid,
                                 segment_end_ts);
        } else if (op == WRITE_OP_UPDATE) {
            if (relation_read_at_ts(rel, rid, segment_end_ts, &row) != 0)
                continue;
            if (col_store_patch_row_n(col, rid, &row, new_bound) != 0) {
                rv = COL_ERR;
                break;
            }
            if (stats_out)
                stats_out->rows_patched++;
            mark_snap_row_merged(entry_merged, snap, snap_n, new_bound, rid,
                                 segment_end_ts);
        }
    }

    if (rv == 0) {
        uint64_t rid;

        for (rid = old_bound; rid < new_bound; rid++) {
            write_op_t op;
            row_t row;

            if (seen[rid])
                continue;
            seen[rid] = 1;

            op = snap_latest_op_at_ts(snap, snap_n, rid, segment_end_ts);
            if (op == WRITE_OP_DELETE) {
                if (col_store_tombstone_row_n(col, rid, new_bound) != 0) {
                    rv = COL_ERR;
                    break;
                }
                if (stats_out)
                    stats_out->rows_deleted++;
                mark_snap_row_merged(entry_merged, snap, snap_n, new_bound,
                                     rid, segment_end_ts);
            } else if (op == WRITE_OP_INSERT || op == WRITE_OP_UPDATE) {
                if (relation_read_at_ts(rel, rid, segment_end_ts, &row) != 0)
                    continue;
                if (col_store_patch_row_n(col, rid, &row, new_bound) != 0) {
                    rv = COL_ERR;
                    break;
                }
                if (stats_out)
                    stats_out->rows_patched++;
                mark_snap_row_merged(entry_merged, snap, snap_n, new_bound,
                                     rid, segment_end_ts);
            }
        }
    }

    if (rv != 0) {
        col_merge_seen_reset(col, snap, snap_n, new_bound);
        free(entry_merged);
        free(snap);
        col_merge_cleanup(rel, col);
        return COL_ERR;
    }

    relation_txn_lock(rel);
    if (col_delta_apply_snapshot_merge(rel, snap, snap_n, new_bound,
                                       entry_merged) != 0) {
        relation_col_merge_pin_clear(rel);
        col_merge_end(col);
        relation_txn_unlock(rel);
        col_merge_seen_reset(col, snap, snap_n, new_bound);
        free(entry_merged);
        free(snap);
        return COL_ERR;
    }
    atomic_store_explicit(&col->col_base_ts, segment_end_ts,
                          memory_order_release);
    atomic_store_explicit(&col->seed_row_id_bound, new_bound,
                          memory_order_release);
    col->merge_count++;
    relation_col_merge_pin_clear(rel);
    col_merge_end(col);
    relation_txn_unlock(rel);

    col_merge_seen_reset(col, snap, snap_n, new_bound);
    free(entry_merged);
    free(snap);

    if (stats_out)
        stats_out->rows_remaining = col_delta_count(rel);
    return COL_OK;
}

static int
group_result_add(group_result_t *results, uint64_t num_groups, int32_t key,
                 int64_t amount, int64_t quantity, double score)
{
    uint64_t g;

    if (key < 1 || (uint64_t)key > num_groups)
        return -1;

    g = (uint64_t)key - 1;
    results[g].sum_amount += amount;
    results[g].sum_quantity += quantity;
    results[g].sum_score += score;
    results[g].count++;
    return 0;
}

static void
group_result_finalize(group_result_t *results, uint64_t num_groups)
{
    uint64_t g;

    for (g = 0; g < num_groups; g++) {
        if (results[g].count > 0)
            results[g].avg_score =
                results[g].sum_score / (double)results[g].count;
        else
            results[g].avg_score = 0.0;
    }
}

col_plan_mode_t
col_plan_mode(const relation_t *rel)
{
    if (col_merge_busy(rel))
        return COL_PLAN_MERGE_BUSY;

    if (!col_store_get(rel) || !rel->col_delta)
        return COL_PLAN_COLUMN_ONLY;

    return COL_PLAN_OVERLAY;
}

static int
col_aggregate_at_ts(const relation_t *rel, txn_t *txn,
                    group_result_t *results)
{
    const col_store_t *col;
    uint64_t rid;
    uint64_t bound;
    uint64_t merge_seq_start;
    uint64_t merge_seq_end;

    if (!rel || !txn || !results || !rel->txn_state)
        return COL_ERR;
    if (rel->num_groups == 0)
        return COL_ERR;

    col = col_of(rel);
    if (!col || !col->group_key)
        return COL_ERR;

    merge_seq_start = col_merge_seq_load(col);
    if (merge_seq_start & 1u)
        return COL_ERR_MERGE_BUSY;

    bound = col_bound_load(col);
    memset(results, 0, (size_t)rel->num_groups * sizeof(*results));

    for (rid = 0; rid < relation_next_row_id_load(rel); rid++) {
        if (col_delta_contains(rel, rid)) {
            row_t row;

            /* Delta is membership only; overlay visibility via txn_read (SI). */
            if (txn_read(txn, rid, &row) != TXN_OK)
                continue;
            if (group_result_add(results, rel->num_groups, row.group_key,
                                 row.amount, row.quantity, row.score) != 0)
                return COL_ERR;
        } else if (rid < bound && col->group_key[rid] >= 1) {
            if (group_result_add(results, rel->num_groups,
                                 col->group_key[rid], col->amount[rid],
                                 col->quantity[rid], col->score[rid]) != 0)
                return COL_ERR;
        }
    }

    merge_seq_end = col_merge_seq_load(col);
    if (merge_seq_start != merge_seq_end)
        return COL_ERR_MERGE_BUSY;

    group_result_finalize(results, rel->num_groups);
    return COL_OK;
}

int
col_aggregate_visible(const relation_t *rel, group_result_t *results)
{
    txn_t *txn;
    int rv;

    if (!rel || !results)
        return COL_ERR;

    txn = txn_begin((relation_t *)rel);
    if (!txn)
        return COL_ERR;

    rv = col_aggregate_txn(rel, txn, results);
    txn_abort(txn);
    txn_free(txn);
    return rv;
}

int
col_aggregate_txn(const relation_t *rel, txn_t *txn, group_result_t *results)
{
    int rv;

    if (!rel || !txn || !results)
        return COL_ERR;

    rv = col_aggregate_at_ts(rel, txn, results);
    if (rv == COL_ERR_MERGE_BUSY) {
        if (txn_aggregate(txn, results) != 0)
            return COL_ERR;
        return COL_BUSY_ROW_FALLBACK;
    }
    return rv;
}

int
maybe_auto_col_merge(relation_t *rel)
{
    uint64_t base_ts;
    uint64_t min_read_ts;
    size_t active_n;
    int rv;

    if (!rel || !rel->txn_state || !rel->col_store || !rel->col_delta)
        return COL_ERR;

    relation_txn_lock(rel);
    active_n = relation_active_txn_count_locked(rel);
    base_ts = col_store_base_ts(rel);
    min_read_ts = relation_min_read_ts_locked(rel);
    relation_txn_unlock(rel);

    /*
     * Quiescent (no active txns): col_store_merge uses latest_ts as the
     * segment ceiling and skips visibility checks — safe to merge anytime
     * there is delta work. With active readers, wait until min_read_ts has
     * moved past col_base_ts so no snapshot sees a torn column overlay.
     */
    if (active_n > 0 && min_read_ts <= base_ts)
        return COL_OK;

    rv = col_store_merge(rel, NULL);
    if (rv == COL_ERR_VISIBLE_CONFLICT)
        return COL_OK;
    return rv;
}

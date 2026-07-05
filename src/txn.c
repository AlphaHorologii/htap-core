/**
 * @file txn.c
 * @brief MVCC snapshot isolation on relation_t (in-memory).
 *
 * Version metadata lives in each row_t; bulk rows are the initial head.
 * Older snapshots are stored in hist_t nodes (malloc on update/delete only).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "row_gen.h"
#include "txn.h"
#include "col_store.h"
#include "col_delta.h"
#include "genzipf.h"
#include "cpu_mapping.h"
#include "htap_core.h"

#define WS_INIT_CAP 8
#define ACTIVE_INIT 32
#define TXN_POOL_MAX 8

/*
 * Per-thread txn shell pool: reuse txn_t + write_set across begin/free cycles
 * without calloc/malloc on the commit hot path (benchmark: one txn per thread).
 */
static __thread txn_t *tls_txn_pool[TXN_POOL_MAX];
static __thread unsigned tls_txn_pool_n;

/*
 * Thread-local col_delta scratch for commit; avoids malloc when n is small
 * (typical single-op insert/update/delete workload).
 */
#define TLS_COL_ENTRIES_CAP 32
static __thread col_delta_entry_t tls_col_entries[TLS_COL_ENTRIES_CAP];
static __thread col_delta_entry_t *tls_col_entries_big;
static __thread size_t tls_col_entries_big_cap;

/*
 * Commit-path auto-merge is opportunistic maintenance, not a correctness
 * requirement (the col overlay serves reads directly from col_delta). Running
 * it on every commit is pathological: each col_store_merge does work
 * proportional to the seeded row count (rebuild of the in-delta bitmap, dedup
 * scratch buffers), so a per-commit merge turns every write into an
 * O(num_tuples) operation and destroys multi-threaded write throughput. We
 * only attempt a merge once the delta log has grown past a threshold, which
 * bounds the delta size while amortizing merge cost across many writes.
 */
#ifndef HTAP_AUTO_MERGE_DELTA_DEFAULT
#define HTAP_AUTO_MERGE_DELTA_DEFAULT 8192ull
#endif

typedef struct hist_t {
    struct hist_t *older;
    uint64_t begin_ts;
    uint64_t end_ts;
    uint32_t flags;
    uint32_t _pad;
    int32_t group_key;
    uint32_t _pad2;
    int64_t amount;
    int64_t quantity;
    double score;
    uint8_t payload[HTAP_PAYLOAD_BYTES];
} hist_t;

typedef struct write_entry_t {
    uint64_t row_id;
    write_op_t op;
    row_t row;
    int is_delete;
} write_entry_t;

/*
 * Sorted write_set scratch for multi-entry commits; single-entry commits use
 * txn->write_set directly (no memcpy / insertion sort).
 */
static __thread write_entry_t *tls_sorted_heap;
static __thread size_t tls_sorted_heap_cap;

struct txn_t {
    relation_t *relation;
    uint64_t read_ts;
    write_entry_t *write_set;
    size_t write_len;
    size_t write_cap;
    int active;
};

typedef struct txn_state_t {
    _Atomic uint64_t next_commit_ts;
    uint64_t capacity;
    pthread_mutex_t mutex;
    txn_t **active_txns;
    size_t active_len;
    size_t active_cap;
    uint64_t min_read_ts;
    uint64_t col_merge_pin_ts;
    dataset_params_t gen_params;
} txn_state_t;

static txn_state_t *
state_of(const relation_t *rel)
{
    return (txn_state_t *)rel->txn_state;
}

static void unregister_txn(txn_t *txn);
static uint64_t latest_committed_ts(const txn_state_t *st);

/* Delta-length threshold above which a commit attempts an auto-merge. */
static uint64_t
auto_merge_delta_threshold(void)
{
    static _Atomic uint64_t cached = 0;
    uint64_t v = atomic_load_explicit(&cached, memory_order_relaxed);

    if (v == 0) {
        const char *e = getenv("HTAP_AUTO_MERGE_DELTA");

        v = e ? strtoull(e, NULL, 10) : 0;
        if (v == 0)
            v = HTAP_AUTO_MERGE_DELTA_DEFAULT;
        atomic_store_explicit(&cached, v, memory_order_relaxed);
    }
    return v;
}

static row_t *
row_slot(relation_t *rel, uint64_t row_id)
{
    return &rel->rows[row_id];
}

static int
slot_is_empty(const row_t *row)
{
    return row->begin_ts == HTAP_SLOT_EMPTY_TS;
}

static void
row_copy_data_from_hist(const hist_t *h, row_t *out)
{
    out->group_key = h->group_key;
    out->_pad = h->_pad;
    out->amount = h->amount;
    out->quantity = h->quantity;
    out->score = h->score;
    memcpy(out->payload, h->payload, sizeof(out->payload));
}

static void
row_copy_data_to_hist(const row_t *row, hist_t *h)
{
    h->group_key = row->group_key;
    h->_pad = row->_pad;
    h->amount = row->amount;
    h->quantity = row->quantity;
    h->score = row->score;
    memcpy(h->payload, row->payload, sizeof(h->payload));
}

static void
row_apply_data(row_t *dst, const row_t *src)
{
    dst->group_key = src->group_key;
    dst->_pad = src->_pad;
    dst->amount = src->amount;
    dst->quantity = src->quantity;
    dst->score = src->score;
    memcpy(dst->payload, src->payload, sizeof(dst->payload));
}

static int
head_visible(const row_t *head, uint64_t read_ts)
{
    if (slot_is_empty(head))
        return 0;
    if (head->flags & HTAP_ROW_F_DELETED)
        return 0;
    if (head->begin_ts > read_ts)
        return 0;
    if (head->end_ts != HTAP_TS_INFINITY && head->end_ts <= read_ts)
        return 0;
    return 1;
}

static int
hist_visible(const hist_t *h, uint64_t read_ts)
{
    if (!h || (h->flags & HTAP_ROW_F_DELETED))
        return 0;
    if (h->begin_ts > read_ts)
        return 0;
    if (h->end_ts != HTAP_TS_INFINITY && h->end_ts <= read_ts)
        return 0;
    return 1;
}

static int
read_slot_visible(relation_t *rel, uint64_t row_id, uint64_t read_ts,
                  row_t *out)
{
    row_t *head;
    hist_t *h;

    if (row_id >= rel->capacity || !out)
        return -1;

    head = row_slot(rel, row_id);
    if (head_visible(head, read_ts)) {
        *out = *head;
        return 0;
    }

    for (h = head->older; h; h = h->older) {
        if (hist_visible(h, read_ts)) {
            row_copy_data_from_hist(h, out);
            out->begin_ts = h->begin_ts;
            out->end_ts = h->end_ts;
            out->older = NULL;
            out->flags = 0;
            out->_mvcc_pad = 0;
            return 0;
        }
    }
    return -1;
}

static void
free_hist_chain(hist_t *h)
{
    while (h) {
        hist_t *o = h->older;
        free(h);
        h = o;
    }
}

static void
recompute_min_read_ts(txn_state_t *st)
{
    size_t i;

    if (st->active_len == 0) {
        st->min_read_ts =
            atomic_load_explicit(&st->next_commit_ts, memory_order_relaxed);
        return;
    }
    st->min_read_ts = st->active_txns[0]->read_ts;
    for (i = 1; i < st->active_len; i++) {
        if (st->active_txns[i]->read_ts < st->min_read_ts)
            st->min_read_ts = st->active_txns[i]->read_ts;
    }
}

static uint64_t
txn_prune_floor(txn_state_t *st)
{
    uint64_t floor;

    recompute_min_read_ts(st);
    floor = st->min_read_ts;
    if (st->col_merge_pin_ts > 0 && st->col_merge_pin_ts < floor)
        floor = st->col_merge_pin_ts;
    return floor;
}

static void
prune_hist_chain(hist_t **link, uint64_t min_read_ts)
{
    while (*link) {
        hist_t *h = *link;
        if (h->end_ts == HTAP_TS_INFINITY || h->end_ts > min_read_ts)
            break;
        *link = h->older;
        free(h);
    }
}

static void
prune_row(relation_t *rel, uint64_t row_id, uint64_t min_read_ts)
{
    row_t *head;

    if (row_id >= rel->capacity)
        return;

    head = row_slot(rel, row_id);
    prune_hist_chain(&head->older, min_read_ts);

    if ((head->flags & HTAP_ROW_F_DELETED) && head->end_ts != HTAP_TS_INFINITY &&
        head->end_ts <= min_read_ts) {
        free_hist_chain(head->older);
        head->older = NULL;
        row_mvcc_init_empty(head);
    }
}

static int
read_chain_visible(txn_state_t *st, relation_t *rel, uint64_t row_id,
                   uint64_t read_ts, row_t *out)
{
    int ok;

    pthread_mutex_lock(&st->mutex);
    ok = read_slot_visible(rel, row_id, read_ts, out);
    pthread_mutex_unlock(&st->mutex);
    return ok;
}

static htap_cap_err_t
ensure_capacity_locked(txn_state_t *st, relation_t *rel,
                       uint64_t need_row_id)
{
    uint64_t new_cap;
    size_t i;
    uint64_t old_cap;
    htap_cap_err_t grv;

    if (need_row_id >= rel->map_max)
        return HTAP_CAP_FULL;

    if (need_row_id < st->capacity)
        return HTAP_CAP_OK;

    old_cap = st->capacity;

    new_cap = st->capacity ? st->capacity : 64;
    while (new_cap <= need_row_id)
        new_cap *= 2;
    if (new_cap > rel->map_max)
        new_cap = rel->map_max;

    if (rel->rows) {
        grv = htap_row_store_grow(rel->rows, rel->map_bytes, old_cap, new_cap,
                                  rel->map_max);
        if (grv != HTAP_CAP_OK)
            return grv;
        for (i = (size_t)old_cap; i < (size_t)new_cap; i++)
            row_mvcc_init_empty(&rel->rows[i]);
    }

    st->capacity = new_cap;
    /*
     * Publish with release so the lock-free fast path in ensure_capacity() can
     * observe committed capacity (which only ever grows) without the mutex.
     */
    __atomic_store_n(&rel->capacity, new_cap, __ATOMIC_RELEASE);
    return HTAP_CAP_OK;
}

static htap_cap_err_t
ensure_capacity(relation_t *rel, uint64_t need_row_id)
{
    txn_state_t *st = state_of(rel);
    htap_cap_err_t rv;
    uint64_t before_cap;

    /*
     * Fast path: capacity only grows, so if a committed slot already covers
     * need_row_id we can skip the global mutex entirely. This removes a
     * serialization point from every insert in the common (no-growth) case.
     */
    if (need_row_id < __atomic_load_n(&rel->capacity, __ATOMIC_ACQUIRE))
        return HTAP_CAP_OK;

    pthread_mutex_lock(&st->mutex);
    before_cap = st->capacity;
    rv = ensure_capacity_locked(st, rel, need_row_id);
    if (rv == HTAP_CAP_OK && st->capacity != before_cap &&
        getenv("HTAP_TXN_LOG_CAP")) {
        printf("[cap] expand old=%llu new=%llu need_row_id=%llu\n",
               (unsigned long long)before_cap, (unsigned long long)st->capacity,
               (unsigned long long)need_row_id);
        fflush(stdout);
    }
    pthread_mutex_unlock(&st->mutex);
    return rv;
}

static txn_err_t
cap_err_to_txn(htap_cap_err_t cap)
{
    if (cap == HTAP_CAP_OK)
        return TXN_OK;
    if (cap == HTAP_CAP_FULL)
        return TXN_NO_MEM;
    return TXN_ERR;
}

static int
write_set_find(const txn_t *txn, uint64_t row_id)
{
    size_t i;
    for (i = 0; i < txn->write_len; i++) {
        if (txn->write_set[i].row_id == row_id)
            return (int)i;
    }
    return -1;
}

static int
write_set_put(txn_t *txn, uint64_t row_id, write_op_t op,
              const row_t *row, int is_delete)
{
    int idx = write_set_find(txn, row_id);
    write_entry_t *e;

    if (idx >= 0) {
        e = &txn->write_set[idx];
    } else {
        if (txn->write_len >= txn->write_cap) {
            size_t nc = txn->write_cap ? txn->write_cap * 2 : WS_INIT_CAP;
            write_entry_t *nw = (write_entry_t *)realloc(
                txn->write_set, nc * sizeof(*nw));
            if (!nw)
                return -1;
            txn->write_set = nw;
            txn->write_cap = nc;
        }
        e = &txn->write_set[txn->write_len++];
        e->row_id = row_id;
    }
    e->op = op;
    e->is_delete = is_delete;
    if (row && !is_delete)
        e->row = *row;
    else
        memset(&e->row, 0, sizeof(e->row));
    return 0;
}

static void
write_set_clear(txn_t *txn)
{
    txn->write_len = 0;
}

static txn_t *
txn_alloc_shell(void)
{
    txn_t *txn;

    txn = (txn_t *)calloc(1, sizeof(*txn));
    if (!txn)
        return NULL;
    txn->write_cap = WS_INIT_CAP;
    txn->write_set =
        (write_entry_t *)malloc(txn->write_cap * sizeof(*txn->write_set));
    if (!txn->write_set) {
        free(txn);
        return NULL;
    }
    return txn;
}

static txn_t *
txn_pool_take(void)
{
    if (tls_txn_pool_n > 0)
        return tls_txn_pool[--tls_txn_pool_n];
    return txn_alloc_shell();
}

static void
txn_pool_put(txn_t *txn)
{
    if (!txn)
        return;
    if (txn->active)
        unregister_txn(txn);
    write_set_clear(txn);
    if (tls_txn_pool_n < TXN_POOL_MAX)
        tls_txn_pool[tls_txn_pool_n++] = txn;
    else {
        free(txn->write_set);
        free(txn);
    }
}

static col_delta_entry_t *
col_entries_scratch(size_t n)
{
    col_delta_entry_t *buf;

    if (n <= TLS_COL_ENTRIES_CAP)
        return tls_col_entries;

    if (n > tls_col_entries_big_cap) {
        size_t nc = tls_col_entries_big_cap ? tls_col_entries_big_cap : 64;
        while (nc < n)
            nc *= 2;
        buf = (col_delta_entry_t *)realloc(tls_col_entries_big,
                                           nc * sizeof(*buf));
        if (!buf)
            return NULL;
        tls_col_entries_big = buf;
        tls_col_entries_big_cap = nc;
    }
    return tls_col_entries_big;
}

static write_entry_t *
sorted_scratch(size_t n, const write_entry_t *src, write_entry_t **heap_out)
{
    write_entry_t *sorted;
    size_t i;

    *heap_out = NULL;
    if (n == 0)
        return NULL;
    if (n == 1)
        return (write_entry_t *)src;

    if (n > tls_sorted_heap_cap) {
        size_t nc = tls_sorted_heap_cap ? tls_sorted_heap_cap : 8;
        while (nc < n)
            nc *= 2;
        sorted = (write_entry_t *)realloc(tls_sorted_heap, nc * sizeof(*sorted));
        if (!sorted)
            return NULL;
        tls_sorted_heap = sorted;
        tls_sorted_heap_cap = nc;
    }
    sorted = tls_sorted_heap;
    memcpy(sorted, src, n * sizeof(*sorted));
    for (i = 1; i < n; i++) {
        write_entry_t key = sorted[i];
        size_t j = i;
        while (j > 0 && sorted[j - 1].row_id > key.row_id) {
            sorted[j] = sorted[j - 1];
            j--;
        }
        sorted[j] = key;
    }
    return sorted;
}

static int
txn_register(txn_t *txn, relation_t *relation)
{
    txn_state_t *st;

    st = state_of(relation);
    pthread_mutex_lock(&st->mutex);
    txn->read_ts = latest_committed_ts(st);
    if (st->active_len >= st->active_cap) {
        size_t nc = st->active_cap ? st->active_cap * 2 : ACTIVE_INIT;
        txn_t **na = (txn_t **)realloc(st->active_txns, nc * sizeof(*na));
        if (!na) {
            pthread_mutex_unlock(&st->mutex);
            return -1;
        }
        st->active_txns = na;
        st->active_cap = nc;
    }
    st->active_txns[st->active_len++] = txn;
    recompute_min_read_ts(st);
    txn->active = 1;
    pthread_mutex_unlock(&st->mutex);
    return 0;
}

#define ROW_ID_BATCH 1024u

static __thread relation_t *tls_row_id_rel;
static __thread uint64_t tls_row_id_next;
static __thread uint64_t tls_row_id_end;

static void
row_id_tls_invalidate(void)
{
    tls_row_id_rel = NULL;
}

static uint64_t
alloc_row_id(relation_t *rel, txn_state_t *st)
{
    if (tls_row_id_rel == rel && tls_row_id_next < tls_row_id_end)
        return tls_row_id_next++;

    pthread_mutex_lock(&st->mutex);
    tls_row_id_rel = rel;
    tls_row_id_next = relation_next_row_id_load(rel);
    tls_row_id_end = tls_row_id_next + ROW_ID_BATCH;
    relation_next_row_id_store(rel, tls_row_id_end);
    pthread_mutex_unlock(&st->mutex);
    return tls_row_id_next++;
}

static int
validate_row(const relation_t *rel, const row_t *row)
{
    if (row->group_key < 1 || (uint64_t)row->group_key > rel->num_groups)
        return -1;
    return 0;
}

static uint64_t
latest_committed_ts(const txn_state_t *st)
{
    uint64_t next =
        atomic_load_explicit(&st->next_commit_ts, memory_order_acquire);

    return next > 0 ? next - 1 : 0;
}

static hist_t *
hist_from_head_snapshot(const row_t *head, uint64_t end_ts)
{
    hist_t *h = (hist_t *)malloc(sizeof(*h));
    if (!h)
        return NULL;
    row_copy_data_to_hist(head, h);
    h->older = head->older;
    h->begin_ts = head->begin_ts;
    h->end_ts = end_ts;
    h->flags = head->flags;
    return h;
}

int
relation_init_txn_phased(relation_t *relation,
                             const dataset_params_t *params,
                             double *txn_attach_sec,
                             double *col_seed_sec)
{
    txn_state_t *st;
    struct timespec t0;
    struct timespec t1;

    if (!relation || !relation->rows || !params)
        return -1;
    if (relation->txn_state)
        relation_fini_txn(relation);

    clock_gettime(CLOCK_MONOTONIC, &t0);

    st = (txn_state_t *)calloc(1, sizeof(*st));
    if (!st)
        return -1;

    st->capacity = relation->capacity;
    relation_next_row_id_store(relation, relation->num_tuples);
    row_id_tls_invalidate();
    atomic_store_explicit(&st->next_commit_ts, 1, memory_order_relaxed);
    st->min_read_ts = 0;
    st->gen_params = *params;
    pthread_mutex_init(&st->mutex, NULL);

    relation->txn_state = st;

    if (!relation->col_store) {
        col_store_t *col = col_store_create();
        col_delta_t *delta = col_delta_create();

        if (!col || !delta) {
            col_store_destroy(col);
            col_delta_destroy(delta);
            relation_fini_txn(relation);
            return -1;
        }
        col_store_attach(relation, col);
        col_delta_attach(relation, delta);
        if (col_delta_reserve(delta, relation->map_max) != 0) {
            col_store_destroy(col);
            col_delta_destroy(delta);
            relation_fini_txn(relation);
            return -1;
        }
    }

    clock_gettime(CLOCK_MONOTONIC, &t1);
    if (txn_attach_sec)
        *txn_attach_sec = (double)(t1.tv_sec - t0.tv_sec) +
                          (double)(t1.tv_nsec - t0.tv_nsec) / 1e9;

    clock_gettime(CLOCK_MONOTONIC, &t0);
    if (col_store_seed(relation, latest_committed_ts(st)) != 0) {
        relation_fini_txn(relation);
        return -1;
    }
    clock_gettime(CLOCK_MONOTONIC, &t1);
    if (col_seed_sec)
        *col_seed_sec = (double)(t1.tv_sec - t0.tv_sec) +
                        (double)(t1.tv_nsec - t0.tv_nsec) / 1e9;

    if (relation->map_max > st->capacity) {
        pthread_mutex_lock(&st->mutex);
        if (ensure_capacity_locked(st, relation, relation->map_max - 1) !=
            HTAP_CAP_OK) {
            pthread_mutex_unlock(&st->mutex);
            relation_fini_txn(relation);
            return -1;
        }
        pthread_mutex_unlock(&st->mutex);
    }

    return 0;
}

int
relation_init_txn(relation_t *relation,
                      const dataset_params_t *params)
{
    return relation_init_txn_phased(relation, params, NULL, NULL);
}

void
relation_fini_txn(relation_t *relation)
{
    txn_state_t *st;
    uint64_t i;

    if (!relation)
        return;

    if (relation->col_store) {
        col_store_destroy((col_store_t *)relation->col_store);
        relation->col_store = NULL;
    }
    if (relation->col_delta) {
        col_delta_destroy((col_delta_t *)relation->col_delta);
        relation->col_delta = NULL;
    }

    if (!relation->txn_state)
        return;

    st = state_of(relation);
    if (relation->rows) {
        for (i = 0; i < st->capacity; i++) {
            row_t *head = row_slot(relation, i);
            free_hist_chain(head->older);
            head->older = NULL;
        }
    }
    free(st->active_txns);
    pthread_mutex_destroy(&st->mutex);
    free(st);
    relation->txn_state = NULL;
}

/** Prune version chains for rows touched by this transaction (write_set). */
static void
gc_write_set(relation_t *relation, const write_entry_t *entries,
             size_t n)
{
    txn_state_t *st = state_of(relation);
    size_t i;
    uint64_t floor;

    if (!st || !entries || n == 0)
        return;

    pthread_mutex_lock(&st->mutex);
    floor = txn_prune_floor(st);
    for (i = 0; i < n; i++)
        prune_row(relation, entries[i].row_id, floor);
    pthread_mutex_unlock(&st->mutex);
}

static int
gc_internal(relation_t *relation, uint64_t *reclaimed_out)
{
    txn_state_t *st = state_of(relation);
    uint64_t i;
    uint64_t floor;

    if (!st)
        return -1;

    pthread_mutex_lock(&st->mutex);
    floor = txn_prune_floor(st);
    for (i = 0; i < st->capacity; i++)
        prune_row(relation, i, floor);
    pthread_mutex_unlock(&st->mutex);

    if (reclaimed_out)
        *reclaimed_out = 0;
    return 0;
}

int
txn_gc(relation_t *relation)
{
    return gc_internal(relation, NULL);
}

txn_t *
txn_begin(relation_t *relation)
{
    txn_t *txn;

    if (!relation || !relation->txn_state)
        return NULL;

    txn = txn_pool_take();
    if (!txn)
        return NULL;

    txn->relation = relation;
    if (txn_register(txn, relation) != 0) {
        txn_pool_put(txn);
        return NULL;
    }

    return txn;
}

int
txn_reopen(txn_t *txn, relation_t *relation)
{
    if (!txn || !relation || !relation->txn_state)
        return -1;
    if (txn->active)
        return -1;

    txn->relation = relation;
    write_set_clear(txn);
    return txn_register(txn, relation);
}

static void
unregister_txn(txn_t *txn)
{
    txn_state_t *st;
    size_t i;

    if (!txn || !txn->active)
        return;
    st = state_of(txn->relation);
    pthread_mutex_lock(&st->mutex);
    for (i = 0; i < st->active_len; i++) {
        if (st->active_txns[i] == txn) {
            st->active_txns[i] = st->active_txns[st->active_len - 1];
            st->active_len--;
            break;
        }
    }
    recompute_min_read_ts(st);
    txn->active = 0;
    pthread_mutex_unlock(&st->mutex);
}

void
txn_abort(txn_t *txn)
{
    if (!txn)
        return;
    write_set_clear(txn);
    unregister_txn(txn);
}

static int
ww_conflict_locked(relation_t *rel, uint64_t row_id, uint64_t read_ts)
{
    row_t *head;

    if (row_id >= rel->capacity)
        return 0;
    head = row_slot(rel, row_id);
    if (slot_is_empty(head))
        return 0;
    return head->begin_ts > read_ts;
}

int
txn_commit(txn_t *txn)
{
    txn_state_t *st;
    relation_t *rel;
    uint64_t commit_ts;
    size_t i;
    size_t n;
    write_entry_t *sorted = NULL;
    write_entry_t *sorted_heap = NULL;
    hist_t **snaps = NULL;
    int consumed = 0;
    int rv = TXN_ABORTED;

    if (!txn || !txn->active)
        return TXN_INVALID;

    rel = txn->relation;
    st = state_of(rel);

    if (txn->write_len == 0) {
        unregister_txn(txn);
        return TXN_OK;
    }

    n = txn->write_len;
    sorted = sorted_scratch(n, txn->write_set, &sorted_heap);
    if (!sorted)
        return TXN_ERR;

    pthread_mutex_lock(&st->mutex);

    commit_ts =
        atomic_load_explicit(&st->next_commit_ts, memory_order_relaxed);

    /*
     * Commit is applied in two phases so it is atomic w.r.t. failure:
     * every fallible step (conflict/slot validation, capacity growth, undo
     * snapshot allocation, and the col-delta record) runs BEFORE any row
     * version is mutated in place. This guarantees the install phase below
     * cannot fail partway, which would otherwise leave the row store mutated
     * while col_delta/next_commit_ts were skipped (stale column overlay + a
     * reused commit timestamp).
     */

    /* Phase 1: validate and grow capacity (no version mutation yet). */
    for (i = 0; i < n; i++) {
        const write_entry_t *e = &sorted[i];

        if (e->op == WRITE_OP_INSERT) {
            if (e->row_id < rel->capacity &&
                !slot_is_empty(row_slot(rel, e->row_id)))
                goto fail;
            if (e->row_id >= st->capacity &&
                ensure_capacity_locked(st, rel, e->row_id) != HTAP_CAP_OK)
                goto fail;
        } else {
            if (ww_conflict_locked(rel, e->row_id, txn->read_ts))
                goto fail;
            if (e->row_id >= rel->capacity ||
                slot_is_empty(row_slot(rel, e->row_id)))
                goto fail;
        }
    }

    /* Phase 2: pre-allocate undo snapshots for update/delete entries. */
    snaps = (hist_t **)calloc(n, sizeof(*snaps));
    if (!snaps)
        goto fail;
    for (i = 0; i < n; i++) {
        if (sorted[i].op == WRITE_OP_INSERT)
            continue;
        snaps[i] = hist_from_head_snapshot(row_slot(rel, sorted[i].row_id),
                                           commit_ts);
        if (!snaps[i])
            goto fail;
    }

    /* Phase 2b: record the column-store delta (fallible) before install. */
    if (rel->col_store && rel->col_delta && n > 0) {
        col_delta_entry_t *col_entries;
        uint64_t seed_bound = col_store_seed_bound(rel);

        col_entries = col_entries_scratch(n);
        if (!col_entries)
            goto fail;
        for (i = 0; i < n; i++) {
            col_entries[i].row_id = sorted[i].row_id;
            col_entries[i].op = sorted[i].op;
        }
        if (col_store_on_commit(rel,
                                (const col_write_entry_t *)col_entries,
                                n, commit_ts) != 0 ||
            col_delta_on_commit(rel, col_entries, n, commit_ts,
                                seed_bound) != 0) {
            goto fail;
        }
    }

    /* Phase 3: install row versions. This phase is infallible. */
    for (i = 0; i < n; i++) {
        const write_entry_t *e = &sorted[i];
        row_t *head = row_slot(rel, e->row_id);

        if (e->op == WRITE_OP_INSERT) {
            row_apply_data(head, &e->row);
            head->begin_ts = commit_ts;
            head->end_ts = HTAP_TS_INFINITY;
            head->older = NULL;
            head->flags = 0;
            rel->num_tuples++;
        } else {
            head->older = snaps[i];
            if (e->is_delete) {
                head->flags = HTAP_ROW_F_DELETED;
                memset(head->payload, 0, sizeof(head->payload));
                head->group_key = 0;
                head->amount = 0;
                head->quantity = 0;
                head->score = 0.0;
                rel->num_tuples--;
            } else {
                row_apply_data(head, &e->row);
                head->flags = 0;
            }
            head->begin_ts = commit_ts;
            head->end_ts = HTAP_TS_INFINITY;
            prune_row(rel, e->row_id, txn_prune_floor(st));
        }
    }
    consumed = 1;

    atomic_store_explicit(&st->next_commit_ts, commit_ts + 1,
                          memory_order_release);
    rv = TXN_OK;
fail:
    if (snaps) {
        if (!consumed) {
            for (i = 0; i < n; i++) {
                if (sorted[i].op != WRITE_OP_INSERT)
                    free(snaps[i]);
            }
        }
        free(snaps);
    }
    pthread_mutex_unlock(&st->mutex);

    if (rv == TXN_OK) {
        unregister_txn(txn);
        gc_write_set(rel, sorted, n);
        /*
         * Only attempt the (expensive) column merge once the delta has grown
         * enough to be worth it. col_delta_count() is a racy read of the delta
         * length, which is fine: an occasional early/late attempt is harmless
         * and this keeps the common commit off the merge lock entirely.
         */
        if (col_delta_count(rel) >= auto_merge_delta_threshold())
            (void)maybe_auto_col_merge(rel);
    } else {
        unregister_txn(txn);
    }

    free(sorted_heap);
    write_set_clear(txn);
    return rv;
}

int
txn_read(txn_t *txn, uint64_t row_id, row_t *out)
{
    int idx;
    txn_state_t *st;

    if (!txn || !out || !txn->active)
        return TXN_INVALID;

    idx = write_set_find(txn, row_id);
    if (idx >= 0) {
        if (txn->write_set[idx].is_delete)
            return TXN_NOT_FOUND;
        *out = txn->write_set[idx].row;
        return TXN_OK;
    }

    st = state_of(txn->relation);
    if (read_chain_visible(st, txn->relation, row_id, txn->read_ts, out) != 0)
        return TXN_NOT_FOUND;
    return TXN_OK;
}

int
txn_aggregate(txn_t *txn, group_result_t *results)
{
    relation_t *rel;
    uint64_t rid;
    uint64_t g;

    if (!txn || !txn->active || !results)
        return -1;

    rel = txn->relation;
    if (!rel || !rel->txn_state || rel->num_groups == 0)
        return -1;

    memset(results, 0, (size_t)rel->num_groups * sizeof(*results));

    for (rid = 0; rid < relation_next_row_id_load(rel); rid++) {
        row_t row;
        int32_t key;

        if (txn_read(txn, rid, &row) != TXN_OK)
            continue;

        key = row.group_key;
        if (key < 1 || (uint64_t)key > rel->num_groups)
            return -1;

        g = (uint64_t)key - 1;
        results[g].sum_amount += row.amount;
        results[g].sum_quantity += row.quantity;
        results[g].sum_score += row.score;
        results[g].count++;
    }

    for (g = 0; g < rel->num_groups; g++) {
        if (results[g].count > 0)
            results[g].avg_score =
                results[g].sum_score / (double)results[g].count;
        else
            results[g].avg_score = 0.0;
    }
    return 0;
}

void
txn_free(txn_t *txn)
{
    txn_pool_put(txn);
}

int
txn_insert(txn_t *txn, const row_t *row)
{
    relation_t *rel;
    txn_state_t *st;
    uint64_t row_id;

    if (!txn || !row || !txn->active)
        return TXN_INVALID;
    rel = txn->relation;
    st = state_of(rel);
    if (validate_row(rel, row) != 0)
        return TXN_ERR;

    row_id = alloc_row_id(rel, st);

    {
        txn_err_t trv = cap_err_to_txn(ensure_capacity(rel, row_id));
        if (trv != TXN_OK)
            return trv;
    }

    if (write_set_put(txn, row_id, WRITE_OP_INSERT, row, 0) != 0)
        return TXN_ERR;
    return TXN_OK;
}

int
txn_insert_gen(txn_t *txn, const dataset_params_t *params,
               uint64_t gen_ix, uint64_t *out_row_id)
{
    relation_t *rel;
    txn_state_t *st;
    row_t row;
    uint64_t row_id;
    txn_err_t trv;

    if (!txn || !params || !txn->active)
        return TXN_INVALID;

    rel = txn->relation;
    st = state_of(rel);

    row_id = alloc_row_id(rel, st);
    trv = cap_err_to_txn(ensure_capacity(rel, row_id));
    if (trv != TXN_OK)
        return trv;

    row_fill_for_insert(&row, params, gen_ix);
    if (validate_row(rel, &row) != 0)
        return TXN_ERR;

    if (write_set_put(txn, row_id, WRITE_OP_INSERT, &row, 0) != 0)
        return TXN_ERR;

    if (out_row_id)
        *out_row_id = row_id;
    return TXN_OK;
}

int
txn_update(txn_t *txn, uint64_t row_id, const row_t *row)
{
    row_t cur;

    if (!txn || !row || !txn->active)
        return TXN_INVALID;
    if (validate_row(txn->relation, row) != 0)
        return TXN_ERR;

    if (write_set_find(txn, row_id) < 0) {
        if (txn_read(txn, row_id, &cur) != TXN_OK)
            return TXN_NOT_FOUND;
    }

    if (write_set_put(txn, row_id, WRITE_OP_UPDATE, row, 0) != 0)
        return TXN_ERR;
    return TXN_OK;
}

int
txn_delete(txn_t *txn, uint64_t row_id)
{
    if (!txn || !txn->active)
        return TXN_INVALID;

    if (write_set_find(txn, row_id) < 0) {
        row_t cur;
        if (txn_read(txn, row_id, &cur) != TXN_OK)
            return TXN_NOT_FOUND;
    }

    if (write_set_put(txn, row_id, WRITE_OP_DELETE, NULL, 1) != 0)
        return TXN_ERR;
    return TXN_OK;
}

uint64_t
relation_latest_committed_ts(const relation_t *relation)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return 0;
    st = state_of(relation);
    return latest_committed_ts(st);
}

void
relation_txn_lock(relation_t *relation)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return;
    st = state_of(relation);
    pthread_mutex_lock(&st->mutex);
}

void
relation_txn_unlock(relation_t *relation)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return;
    st = state_of(relation);
    pthread_mutex_unlock(&st->mutex);
}

uint64_t
relation_latest_committed_ts_locked(const relation_t *relation)
{
    if (!relation || !relation->txn_state)
        return 0;
    return latest_committed_ts(state_of(relation));
}

size_t
relation_active_txn_count_locked(const relation_t *relation)
{
    if (!relation || !relation->txn_state)
        return 0;
    return state_of(relation)->active_len;
}

uint64_t
relation_min_read_ts_locked(const relation_t *relation)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return 0;
    st = state_of(relation);
    if (st->active_len == 0)
        return 0;
    return st->min_read_ts;
}

int
relation_bootstrap_timestamps(relation_t *relation, uint64_t target_latest_ts)
{
    txn_state_t *st;
    uint64_t cur_latest;
    uint64_t rid;

    if (!relation || !relation->txn_state || !relation->rows)
        return -1;

    st = state_of(relation);
    pthread_mutex_lock(&st->mutex);

    if (st->active_len > 0) {
        pthread_mutex_unlock(&st->mutex);
        return -1;
    }

    cur_latest = latest_committed_ts(st);
    if (target_latest_ts < cur_latest) {
        pthread_mutex_unlock(&st->mutex);
        return -1;
    }

    atomic_store_explicit(&st->next_commit_ts, target_latest_ts + 1,
                          memory_order_release);

    for (rid = 0; rid < relation_next_row_id_load(relation); rid++) {
        row_t *head = row_slot(relation, rid);

        if (slot_is_empty(head))
            continue;
        free_hist_chain(head->older);
        head->older = NULL;
        head->begin_ts = target_latest_ts;
        head->end_ts = HTAP_TS_INFINITY;
    }

    pthread_mutex_unlock(&st->mutex);
    return 0;
}

void
relation_col_merge_pin_set(relation_t *relation, uint64_t merge_ts)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return;
    st = state_of(relation);
    st->col_merge_pin_ts = merge_ts;
}

void
relation_col_merge_pin_clear(relation_t *relation)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state)
        return;
    st = state_of(relation);
    st->col_merge_pin_ts = 0;
}

int
relation_read_at_ts(const relation_t *relation, uint64_t row_id,
                    uint64_t read_ts, row_t *out)
{
    txn_state_t *st;

    if (!relation || !relation->txn_state || !out)
        return -1;
    st = state_of(relation);
    return read_chain_visible(st, relation, row_id, read_ts, out);
}

uint64_t
txn_read_ts(const txn_t *txn)
{
    if (!txn || !txn->active)
        return 0;
    return txn->read_ts;
}

int
relation_row_live(const relation_t *relation, uint64_t row_id)
{
    txn_t *txn;
    row_t dummy;
    int live;

    if (!relation || !relation->txn_state)
        return 0;

    txn = txn_begin((relation_t *)relation);
    if (!txn)
        return 0;
    live = (txn_read(txn, row_id, &dummy) == TXN_OK);
    txn_abort(txn);
    txn_free(txn);
    return live;
}

int
aggregate_visible(const relation_t *relation,
                      group_result_t *results)
{
    txn_t *txn;
    int rv;
    relation_t *rel;

    if (!relation || !results)
        return -1;

    txn = txn_begin(relation);
    if (!txn)
        return -1;

    rel = txn->relation;
    rv = txn_aggregate(txn, results);
    txn_abort(txn);
    txn_free(txn);
    if (rv == 0)
        (void)maybe_auto_col_merge(rel);
    return rv;
}

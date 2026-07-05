/**
 * @file col_delta.c
 * @brief Delta log for column-store overlay (prefix updates + tail inserts).
 *
 * Memory layout mirrors row/column stores: mmap VA reserve at map_max,
 * mprotect commit up front — no realloc on the commit hot path.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "col_delta.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#include "col_store.h"
#include "types.h"

struct col_delta_t {
    col_delta_entry_t *entries;
    size_t len;
    uint64_t entries_reserved;
    size_t entries_map_bytes;

    _Atomic uint8_t *in_delta;
    uint64_t in_delta_reserved;
    size_t in_delta_map_bytes;
};

static col_delta_t *
delta_of(const relation_t *rel)
{
    return (col_delta_t *)rel->col_delta;
}

static int
delta_slots_overflow(uint64_t slots, size_t elem_size)
{
    size_t bytes;

    if (slots == 0)
        return 0;
    if (slots > (uint64_t)(SIZE_MAX / elem_size))
        return 1;
    bytes = (size_t)slots * elem_size;
    if (bytes > (size_t)PTRDIFF_MAX)
        return 1;
    return 0;
}

static void *
delta_mmap_reserve(size_t elem_size, uint64_t max_slots, size_t *map_bytes_out)
{
    size_t map_bytes;
    void *p;

    if (!map_bytes_out)
        return MAP_FAILED;

    if (max_slots == 0) {
        *map_bytes_out = 0;
        return NULL;
    }
    if (delta_slots_overflow(max_slots, elem_size))
        return MAP_FAILED;

    map_bytes = (size_t)max_slots * elem_size;
    p = mmap(NULL, map_bytes, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED)
        return MAP_FAILED;

    *map_bytes_out = map_bytes;
    return p;
}

static int
delta_mprotect_commit(void *base, size_t map_bytes, uint64_t slots,
                      size_t elem_size)
{
    size_t commit_bytes;

    if (!base || slots == 0)
        return 0;

    commit_bytes = (size_t)slots * elem_size;
    if (commit_bytes > map_bytes)
        return -1;
    if (mprotect(base, commit_bytes, PROT_READ | PROT_WRITE) != 0)
        return -1;
    return 0;
}

static void
delta_unmap(void *base, size_t map_bytes)
{
    if (base && map_bytes > 0)
        munmap(base, map_bytes);
}

static void
delta_unmap_all(col_delta_t *delta)
{
    if (!delta)
        return;

    if (delta->entries && delta->entries_map_bytes > 0)
        delta_unmap(delta->entries, delta->entries_map_bytes);
    if (delta->in_delta && delta->in_delta_map_bytes > 0)
        delta_unmap((void *)delta->in_delta, delta->in_delta_map_bytes);

    delta->entries = NULL;
    delta->in_delta = NULL;
    delta->entries_map_bytes = 0;
    delta->in_delta_map_bytes = 0;
    delta->entries_reserved = 0;
    delta->in_delta_reserved = 0;
    delta->len = 0;
}

static void
in_delta_set_locked(col_delta_t *delta, uint64_t row_id, uint8_t val)
{
    if (!delta->in_delta || row_id >= delta->in_delta_reserved)
        return;
    atomic_store_explicit(&delta->in_delta[row_id], val, memory_order_release);
}

static uint8_t
in_delta_get(const col_delta_t *delta, uint64_t row_id)
{
    if (!delta->in_delta || row_id >= delta->in_delta_reserved)
        return 0;
    return atomic_load_explicit(&delta->in_delta[row_id], memory_order_acquire);
}

static void
in_delta_clear_prefix_locked(col_delta_t *delta, uint64_t bound)
{
    if (!delta->in_delta || bound == 0)
        return;
    if (bound > delta->in_delta_reserved)
        bound = delta->in_delta_reserved;
    memset((void *)delta->in_delta, 0, (size_t)bound);
}

col_delta_t *
col_delta_create(void)
{
    return (col_delta_t *)calloc(1, sizeof(col_delta_t));
}

int
col_delta_reserve(col_delta_t *delta, uint64_t map_max)
{
    void *entries_p;
    void *bitmap_p;

    if (!delta)
        return -1;

    if (map_max == 0)
        map_max = (uint64_t)HTAP_ROW_MAP_MIN_SLOTS;

    if (delta->entries || delta->in_delta) {
        if (delta->entries_reserved >= map_max &&
            delta->in_delta_reserved >= map_max)
            return 0;
        return -1;
    }

    entries_p = delta_mmap_reserve(sizeof(col_delta_entry_t), map_max,
                                   &delta->entries_map_bytes);
    bitmap_p = delta_mmap_reserve(sizeof(uint8_t), map_max,
                                  &delta->in_delta_map_bytes);

    if (entries_p == MAP_FAILED || bitmap_p == MAP_FAILED) {
        delta_unmap_all(delta);
        return -1;
    }

    if (delta_mprotect_commit(entries_p, delta->entries_map_bytes, map_max,
                              sizeof(col_delta_entry_t)) != 0 ||
        delta_mprotect_commit(bitmap_p, delta->in_delta_map_bytes, map_max,
                              sizeof(uint8_t)) != 0) {
        delta_unmap_all(delta);
        return -1;
    }

    delta->entries = (col_delta_entry_t *)entries_p;
    delta->in_delta = (_Atomic uint8_t *)bitmap_p;
    delta->entries_reserved = map_max;
    delta->in_delta_reserved = map_max;
    delta->len = 0;
    return 0;
}

void
col_delta_destroy(col_delta_t *delta)
{
    if (!delta)
        return;
    delta_unmap_all(delta);
    free(delta);
}

void
col_delta_attach(relation_t *rel, col_delta_t *delta)
{
    if (rel)
        rel->col_delta = delta;
}

int
col_delta_contains(const relation_t *rel, uint64_t row_id)
{
    const col_delta_t *delta = delta_of(rel);

    if (!delta)
        return 0;
    return in_delta_get(delta, row_id) != 0;
}

static int
delta_push(col_delta_t *delta, uint64_t row_id, write_op_t op,
           uint64_t commit_ts)
{
    if (!delta->entries || delta->len >= delta->entries_reserved)
        return -1;

    delta->entries[delta->len].row_id = row_id;
    delta->entries[delta->len].op = op;
    delta->entries[delta->len].commit_ts = commit_ts;
    delta->len++;
    return 0;
}

int
col_delta_on_commit(relation_t *rel,
                    const col_delta_entry_t *entries, size_t n,
                    uint64_t commit_ts, uint64_t seed_row_id_bound)
{
    col_delta_t *delta;
    size_t i;
    uint64_t bound;

    if (!rel || (n > 0 && !entries))
        return -1;

    delta = delta_of(rel);
    if (!delta || n == 0)
        return 0;

    bound = rel->col_store ? col_store_seed_bound(rel) : seed_row_id_bound;

    for (i = 0; i < n; i++) {
        uint64_t row_id = entries[i].row_id;
        write_op_t op = entries[i].op;

        if (op == WRITE_OP_INSERT) {
            if (row_id < bound)
                continue;
        }

        if (delta_push(delta, row_id, op, commit_ts) != 0)
            return -1;
        in_delta_set_locked(delta, row_id, 1);
    }
    return 0;
}

int
col_delta_foreach(const relation_t *rel, col_delta_fn_t fn, void *ctx)
{
    const col_delta_t *delta;
    size_t i;

    if (!rel || !fn)
        return -1;

    delta = delta_of(rel);
    if (!delta)
        return 0;

    for (i = 0; i < delta->len; i++) {
        const col_delta_entry_t *e = &delta->entries[i];
        int rv = fn(rel, e->row_id, e->op, ctx);

        if (rv != 0)
            return rv;
    }
    return 0;
}

size_t
col_delta_count(const relation_t *rel)
{
    const col_delta_t *delta = delta_of(rel);

    if (!delta)
        return 0;
    return delta->len;
}

write_op_t
col_delta_latest_op(const relation_t *rel, uint64_t row_id)
{
    const col_delta_t *delta;
    size_t i;

    delta = delta_of(rel);
    if (!delta || !delta->entries || delta->len == 0)
        return 0;

    for (i = delta->len; i > 0; i--) {
        if (delta->entries[i - 1].row_id == row_id)
            return delta->entries[i - 1].op;
    }
    return 0;
}

static size_t
compact_entries(col_delta_entry_t *entries, size_t len,
                int (*keep_fn)(size_t idx, const col_delta_entry_t *e,
                               void *ctx),
                void *ctx)
{
    size_t i;
    size_t w = 0;

    for (i = 0; i < len; i++) {
        if (!keep_fn(i, &entries[i], ctx))
            continue;
        if (w != i)
            entries[w] = entries[i];
        w++;
    }
    return w;
}

typedef struct drop_prefix_ctx_t {
    uint64_t bound;
} drop_prefix_ctx_t;

static int
keep_after_bound(size_t idx, const col_delta_entry_t *e, void *ctx)
{
    (void)idx;
    return e->row_id >= ((drop_prefix_ctx_t *)ctx)->bound;
}

int
col_delta_drop_prefix(relation_t *rel, uint64_t bound)
{
    col_delta_t *delta;
    drop_prefix_ctx_t ctx;

    if (!rel)
        return -1;

    delta = delta_of(rel);
    if (!delta)
        return 0;

    in_delta_clear_prefix_locked(delta, bound);

    if (delta->len == 0)
        return 0;

    ctx.bound = bound;
    delta->len = compact_entries(delta->entries, delta->len, keep_after_bound,
                                 &ctx);
    return 0;
}

int
col_delta_snapshot_copy(const relation_t *rel, col_delta_entry_t **out,
                        size_t *n_out)
{
    const col_delta_t *delta;
    col_delta_entry_t *copy;

    if (!rel || !out || !n_out)
        return -1;

    delta = delta_of(rel);
    if (!delta) {
        *out = NULL;
        *n_out = 0;
        return 0;
    }

    if (delta->len == 0) {
        *out = NULL;
        *n_out = 0;
        return 0;
    }

    copy = (col_delta_entry_t *)malloc(delta->len * sizeof(*copy));
    if (!copy)
        return -1;
    memcpy(copy, delta->entries, delta->len * sizeof(*copy));
    *out = copy;
    *n_out = delta->len;
    return 0;
}

static int
rebuild_in_delta(col_delta_t *delta, uint64_t seed_bound)
{
    size_t i;

    in_delta_clear_prefix_locked(delta, seed_bound);

    for (i = 0; i < delta->len; i++)
        in_delta_set_locked(delta, delta->entries[i].row_id, 1);
    return 0;
}

typedef struct merge_compact_ctx_t {
    const col_delta_entry_t *snap;
    size_t snap_n;
    const uint8_t *entry_merged;
    uint64_t seed_bound;
} merge_compact_ctx_t;

static int
keep_after_merge(size_t idx, const col_delta_entry_t *e, void *ctx)
{
    const merge_compact_ctx_t *m = (const merge_compact_ctx_t *)ctx;

    if (idx < m->snap_n && m->entry_merged[idx] &&
        m->snap[idx].row_id < m->seed_bound)
        return 0;
    (void)e;
    return 1;
}

int
col_delta_apply_snapshot_merge(relation_t *rel, const col_delta_entry_t *snap,
                               size_t snap_n, uint64_t seed_bound,
                               const uint8_t *entry_merged)
{
    col_delta_t *delta;
    merge_compact_ctx_t ctx;

    if (!rel)
        return -1;
    if (snap_n > 0 && (!snap || !entry_merged))
        return -1;

    delta = delta_of(rel);
    if (!delta)
        return 0;

    if (delta->len == 0 && snap_n == 0)
        return rebuild_in_delta(delta, seed_bound);

    ctx.snap = snap;
    ctx.snap_n = snap_n;
    ctx.entry_merged = entry_merged;
    ctx.seed_bound = seed_bound;
    delta->len = compact_entries(delta->entries, delta->len, keep_after_merge,
                                 &ctx);

    return rebuild_in_delta(delta, seed_bound);
}

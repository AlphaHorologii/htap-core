/**
 * @file txn_workload.c
 * @brief Workload driver: one-txn API (engine-agnostic) + optional parallel clients.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "row_gen.h"
#include "txn.h"
#include "cpu_mapping.h"
#include "genzipf.h"
#include "htap_core.h"

#ifndef HTAP_ZIPF_REBUILD_RATIO_BP_DEFAULT
#define HTAP_ZIPF_REBUILD_RATIO_BP_DEFAULT 100u /* 10% relative growth */
#endif
#ifndef HTAP_ZIPF_REBUILD_MIN_GAP_DEFAULT
#define HTAP_ZIPF_REBUILD_MIN_GAP_DEFAULT 65536u
#endif
#define LIVE_POOL_CAP 64u

struct txn_workload_ctx_t {
    txn_t *txn;
    uint8_t *deleted_flags;
    unsigned deleted_cap;
    int32_t *zipf_buf;
    unsigned zipf_n;
    uint64_t live_pool[LIVE_POOL_CAP];
    unsigned live_pool_n;
    uint64_t *pending_deletes;
    unsigned pending_len;
    unsigned pending_cap;
};

typedef struct {
    relation_t *relation;
    const txn_workload_params_t *params;
    _Atomic uint64_t next_txn_id;
    uint64_t txn_limit;
    txn_workload_stats_t *stats;
    pthread_mutex_t *stats_mu;
} workload_pool_t;

typedef struct {
    workload_pool_t *pool;
} workload_client_arg_t;

static uint32_t
xorshift32(uint32_t *state)
{
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

static double
thread_rand01(uint32_t *state)
{
    return (double)xorshift32(state) / 4294967296.0;
}

#define ABORT_LOG_EVERY  1000u

const char *
txn_abort_reason_name(txn_abort_reason_t reason)
{
    switch (reason) {
    case TXN_ABORT_NOT_FOUND:
        return "not_found";
    case TXN_ABORT_NO_MEM:
        return "no_mem";
    case TXN_ABORT_ERR:
        return "err";
    case TXN_ABORT_COMMIT:
        return "commit";
    default:
        return "none";
    }
}

const char *
txn_err_name(txn_err_t err)
{
    switch (err) {
    case TXN_OK:
        return "ok";
    case TXN_ERR:
        return "err";
    case TXN_NOT_FOUND:
        return "not_found";
    case TXN_CONFLICT:
        return "conflict";
    case TXN_ABORTED:
        return "aborted";
    case TXN_INVALID:
        return "invalid";
    case TXN_NO_MEM:
        return "no_mem";
    default:
        return "unknown";
    }
}

const char *
write_op_name(write_op_t op)
{
    switch (op) {
    case WRITE_OP_INSERT:
        return "insert";
    case WRITE_OP_UPDATE:
        return "update";
    case WRITE_OP_DELETE:
        return "delete";
    default:
        return "-";
    }
}

static txn_abort_reason_t
abort_reason_from_rc(txn_err_t rc)
{
    if (rc == TXN_NOT_FOUND)
        return TXN_ABORT_NOT_FOUND;
    if (rc == TXN_NO_MEM)
        return TXN_ABORT_NO_MEM;
    if (rc == TXN_ABORTED || rc == TXN_CONFLICT)
        return TXN_ABORT_COMMIT;
    return TXN_ABORT_ERR;
}

static void
record_abort(txn_workload_result_t *result, txn_abort_reason_t reason,
             txn_err_t rc, write_op_t op, uint32_t op_idx)
{
    result->committed = 0;
    result->abort_reason = reason;
    result->abort_rc = rc;
    result->abort_op = op;
    result->abort_op_idx = op_idx;
}

static void
maybe_log_abort(uint64_t txn_id, const txn_workload_result_t *result)
{
    static __thread uint64_t abort_seq;
    struct timespec ts;
    struct tm tmv;
    char buf[64];
    const char *log_env;

    if (!result || result->abort_reason == TXN_ABORT_NONE)
        return;
    log_env = getenv("HTAP_TXN_ABORT_LOG");
    if (!log_env)
        return;

    abort_seq++;
    if (strcmp(log_env, "1") != 0) {
        unsigned long every = strtoul(log_env, NULL, 10);
        if (every == 0 || (abort_seq % every) != 0)
            return;
    }

    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tmv);
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tmv);
    printf("[txn-abort] ts=%s.%03ld txn=%llu reason=%s rc=%s op=%s op_idx=%u "
           "seq=%llu\n",
           buf, ts.tv_nsec / 1000000L, (unsigned long long)txn_id,
           txn_abort_reason_name(result->abort_reason),
           txn_err_name(result->abort_rc), write_op_name(result->abort_op),
           (unsigned)result->abort_op_idx,
           (unsigned long long)abort_seq);
    fflush(stdout);
}

static void
stats_add_abort(txn_workload_stats_t *stats, txn_abort_reason_t reason)
{
    if (!stats)
        return;
    stats->aborted_txns++;
    switch (reason) {
    case TXN_ABORT_NOT_FOUND:
        stats->abort_not_found++;
        break;
    case TXN_ABORT_NO_MEM:
        stats->abort_no_mem++;
        break;
    case TXN_ABORT_ERR:
        stats->abort_err++;
        break;
    case TXN_ABORT_COMMIT:
        stats->abort_commit++;
        break;
    default:
        break;
    }
}

void
txn_workload_print_abort_summary(const txn_workload_stats_t *stats)
{
    if (!stats || stats->aborted_txns == 0)
        return;
    printf("[txn-abort-summary] total=%llu not_found=%llu no_mem=%llu err=%llu "
           "commit=%llu\n",
           (unsigned long long)stats->aborted_txns,
           (unsigned long long)stats->abort_not_found,
           (unsigned long long)stats->abort_no_mem,
           (unsigned long long)stats->abort_err,
           (unsigned long long)stats->abort_commit);
    fflush(stdout);
}

static unsigned
zipf_rebuild_ratio_bp(void)
{
    static _Atomic unsigned cached = 0;
    unsigned v = atomic_load_explicit(&cached, memory_order_relaxed);

    if (v == 0) {
        const char *e = getenv("HTAP_ZIPF_REBUILD_RATIO");

        if (e) {
            double r = strtod(e, NULL);

            v = (unsigned)(r * 1000.0);
        } else {
            v = HTAP_ZIPF_REBUILD_RATIO_BP_DEFAULT;
        }
        if (v == 0)
            v = HTAP_ZIPF_REBUILD_RATIO_BP_DEFAULT;
        atomic_store_explicit(&cached, v, memory_order_relaxed);
    }
    return v;
}

static unsigned
zipf_rebuild_min_gap(void)
{
    static _Atomic unsigned cached = 0;
    unsigned v = atomic_load_explicit(&cached, memory_order_relaxed);

    if (v == 0) {
        const char *e = getenv("HTAP_ZIPF_REBUILD_MIN_GAP");

        v = e ? (unsigned)strtoul(e, NULL, 10) : 0;
        if (v == 0)
            v = HTAP_ZIPF_REBUILD_MIN_GAP_DEFAULT;
        atomic_store_explicit(&cached, v, memory_order_relaxed);
    }
    return v;
}

static int
zipf_needs_rebuild(unsigned zipf_n, unsigned n_keys)
{
    unsigned bp;

    if (zipf_n == 0)
        return 1;
    if (n_keys <= zipf_n)
        return 0;
    if (n_keys - zipf_n >= zipf_rebuild_min_gap())
        return 1;
    bp = zipf_rebuild_ratio_bp();
    return (uint64_t)n_keys * 1000ull > (uint64_t)zipf_n * (1000ull + (uint64_t)bp);
}

static int
ensure_deleted_flag_capacity(uint8_t **deleted, unsigned *cap, unsigned need)
{
    uint8_t *nptr;
    unsigned grow;
    if (!deleted || !cap)
        return -1;
    if (*cap >= need)
        return 0;
    grow = (*cap == 0) ? 4096u : (*cap * 2u);
    if (grow < need)
        grow = need;
    nptr = (uint8_t *)realloc(*deleted, (size_t)grow * sizeof(*nptr));
    if (!nptr)
        return -1;
    memset(nptr + *cap, 0, (size_t)(grow - *cap) * sizeof(*nptr));
    *deleted = nptr;
    *cap = grow;
    return 0;
}

static int
mark_deleted(uint8_t **deleted, unsigned *cap, uint64_t rid)
{
    if (rid >= (uint64_t)UINT_MAX)
        return -1;
    if (ensure_deleted_flag_capacity(deleted, cap, (unsigned)rid + 1u) != 0)
        return -1;
    (*deleted)[rid] = 1;
    return 0;
}

static void
live_pool_remove(uint64_t *pool, unsigned *pool_n, uint64_t rid)
{
    unsigned i;

    for (i = 0; i < *pool_n; i++) {
        if (pool[i] != rid)
            continue;
        pool[i] = pool[*pool_n - 1u];
        (*pool_n)--;
        return;
    }
}

static void
live_pool_add(uint64_t *pool, unsigned *pool_n, uint32_t *rng, uint64_t rid)
{
    unsigned i;

    for (i = 0; i < *pool_n; i++) {
        if (pool[i] == rid)
            return;
    }
    if (*pool_n < LIVE_POOL_CAP) {
        pool[(*pool_n)++] = rid;
        return;
    }
    pool[xorshift32(rng) % LIVE_POOL_CAP] = rid;
}

static int
pending_delete_add(uint64_t **pending, unsigned *len, unsigned *cap, uint64_t rid)
{
    uint64_t *np;
    unsigned nc;
    if (!pending || !len || !cap)
        return -1;
    if (*len >= *cap) {
        nc = (*cap == 0) ? 32u : (*cap * 2u);
        np = (uint64_t *)realloc(*pending, (size_t)nc * sizeof(*np));
        if (!np)
            return -1;
        *pending = np;
        *cap = nc;
    }
    (*pending)[(*len)++] = rid;
    return 0;
}

static int
pick_available_row_id(const uint8_t *deleted, unsigned deleted_cap,
                      unsigned n_keys, const int32_t *zipf_buf, unsigned zipf_n,
                      uint32_t *rng, uint64_t *rid_out)
{
    unsigned attempts;

    if (!rid_out || !rng || n_keys == 0)
        return -1;

    for (attempts = 0; attempts < 16; attempts++) {
        unsigned idx;
        if (zipf_buf && zipf_n > 0) {
            unsigned z = (unsigned)zipf_buf[xorshift32(rng) % zipf_n];
            idx = (z > 0) ? (z - 1) : 0;
            if (idx >= n_keys)
                idx = (unsigned)(xorshift32(rng) % n_keys);
        } else {
            idx = (unsigned)(xorshift32(rng) % n_keys);
        }
        if (!deleted || idx >= deleted_cap || !deleted[idx]) {
            *rid_out = idx;
            return 0;
        }
    }
    return -1;
}

static int
pick_live_row_id(txn_t *txn, txn_workload_ctx_t *ctx, unsigned n_keys,
                 const int32_t *zipf_buf, unsigned zipf_n, uint32_t *rng,
                 uint64_t *rid_out)
{
    unsigned attempts;
    unsigned max_attempts = n_keys < 32u ? 32u : 64u;
    unsigned pool_tries;
    uint8_t *deleted;
    unsigned deleted_cap;

    if (!txn || !ctx || !rid_out || !rng || n_keys == 0)
        return -1;

    deleted = ctx->deleted_flags;
    deleted_cap = ctx->deleted_cap;

    pool_tries = ctx->live_pool_n;
    if (pool_tries > 8u)
        pool_tries = 8u;
    for (attempts = 0; attempts < pool_tries; attempts++) {
        uint64_t rid = ctx->live_pool[xorshift32(rng) % ctx->live_pool_n];
        row_t row;

        if (txn_read(txn, rid, &row) == TXN_OK) {
            *rid_out = rid;
            return 0;
        }
        live_pool_remove(ctx->live_pool, &ctx->live_pool_n, rid);
        (void)mark_deleted(&ctx->deleted_flags, &ctx->deleted_cap, rid);
        deleted = ctx->deleted_flags;
        deleted_cap = ctx->deleted_cap;
    }

    for (attempts = 0; attempts < max_attempts; attempts++) {
        uint64_t rid;
        row_t row;

        if (pick_available_row_id(deleted, deleted_cap, n_keys, zipf_buf,
                                  zipf_n, rng, &rid) != 0)
            return -1;
        if (txn_read(txn, rid, &row) == TXN_OK) {
            live_pool_add(ctx->live_pool, &ctx->live_pool_n, rng, rid);
            *rid_out = rid;
            return 0;
        }
        live_pool_remove(ctx->live_pool, &ctx->live_pool_n, rid);
        if (mark_deleted(&ctx->deleted_flags, &ctx->deleted_cap, rid) != 0)
            return -1;
        deleted = ctx->deleted_flags;
        deleted_cap = ctx->deleted_cap;
    }
    return -1;
}

void
txn_workload_ctx_init(txn_workload_ctx_t *ctx)
{
    if (!ctx)
        return;
    memset(ctx, 0, sizeof(*ctx));
}

void
txn_workload_ctx_fini(txn_workload_ctx_t *ctx)
{
    if (!ctx)
        return;
    txn_free(ctx->txn);
    free(ctx->deleted_flags);
    free(ctx->zipf_buf);
    free(ctx->pending_deletes);
    memset(ctx, 0, sizeof(*ctx));
}

txn_workload_ctx_t *
txn_workload_ctx_alloc(void)
{
    txn_workload_ctx_t *ctx = (txn_workload_ctx_t *)calloc(1, sizeof(*ctx));

    if (ctx)
        txn_workload_ctx_init(ctx);
    return ctx;
}

void
txn_workload_ctx_free(txn_workload_ctx_t *ctx)
{
    if (!ctx)
        return;
    txn_workload_ctx_fini(ctx);
    free(ctx);
}

static int
workload_begin_txn(txn_workload_ctx_t *ctx, relation_t *relation, txn_t **txn_out)
{
    if (!ctx || !relation || !txn_out)
        return -1;

    if (!ctx->txn) {
        ctx->txn = txn_begin(relation);
        if (!ctx->txn)
            return -1;
    } else if (txn_reopen(ctx->txn, relation) != 0) {
        return -1;
    }

    *txn_out = ctx->txn;
    return 0;
}

int
txn_run_workload_txn(relation_t *relation,
                         const txn_workload_params_t *p, uint64_t txn_id,
                         txn_workload_ctx_t *ctx,
                         txn_workload_result_t *result)
{
    txn_t *txn;
    uint32_t rng;
    uint64_t gen_ix;
    uint32_t nops;
    uint32_t o;
    unsigned n_keys;
    const int need_key_pick = (p->mix_update + p->mix_delete) > 0.0;

    if (!relation || !p || !ctx || !result)
        return -1;

    memset(result, 0, sizeof(*result));

    rng = p->seed ^ (unsigned)(txn_id * 2654435761u);
    gen_ix = txn_id * ((uint64_t)p->txn_ops_max + 1u);

    n_keys = (unsigned)relation_next_row_id_load(relation);

    if (need_key_pick && p->zipf_skew > 0.0 &&
        zipf_needs_rebuild(ctx->zipf_n, n_keys)) {
        if (ctx->zipf_buf) {
            free(ctx->zipf_buf);
            ctx->zipf_buf = NULL;
            ctx->zipf_n = 0;
        }
        if (n_keys > 0) {
            ctx->zipf_n = n_keys;
            ctx->zipf_buf =
                (int32_t *)malloc((size_t)ctx->zipf_n * sizeof(*ctx->zipf_buf));
            if (ctx->zipf_buf &&
                gen_zipf_i32(ctx->zipf_n, ctx->zipf_n, p->zipf_skew,
                             ctx->zipf_buf) != 0) {
                free(ctx->zipf_buf);
                ctx->zipf_buf = NULL;
                ctx->zipf_n = 0;
            }
        }
    }
    ctx->pending_len = 0;

    if (workload_begin_txn(ctx, relation, &txn) != 0)
        return -1;

    nops = p->txn_ops_min;
    if (p->txn_ops_max > p->txn_ops_min)
        nops += (uint32_t)(xorshift32(&rng) %
                           (p->txn_ops_max - p->txn_ops_min + 1));
    result->nops = nops;

    for (o = 0; o < nops; o++) {
        double r = thread_rand01(&rng);
        double total = p->mix_insert + p->mix_update + p->mix_delete;
        double hi;
        int rc = TXN_OK;
        write_op_t cur_op = 0;

        if (total <= 0.0)
            break;

        hi = p->mix_insert / total;
        if (r < hi) {
            cur_op = WRITE_OP_INSERT;
            rc = txn_insert_gen(txn, &p->row_gen, gen_ix++, NULL);
        } else {
            hi += p->mix_update / total;
            if (r < hi) {
                uint64_t rid;
                row_t row;

                cur_op = WRITE_OP_UPDATE;
                rc = TXN_NOT_FOUND;
                if (pick_live_row_id(txn, ctx, n_keys, ctx->zipf_buf,
                                     ctx->zipf_n, &rng, &rid) == 0 &&
                    txn_read(txn, rid, &row) == TXN_OK) {
                    row_fill_measures(&row, &p->row_gen, rid + txn_id + o);
                    rc = txn_update(txn, rid, &row);
                }
            } else {
                uint64_t rid = 0;

                cur_op = WRITE_OP_DELETE;
                rc = TXN_NOT_FOUND;
                if (pick_live_row_id(txn, ctx, n_keys, ctx->zipf_buf,
                                     ctx->zipf_n, &rng, &rid) == 0)
                    rc = txn_delete(txn, rid);
                if (rc == TXN_OK) {
                    if (pending_delete_add(&ctx->pending_deletes,
                                           &ctx->pending_len,
                                           &ctx->pending_cap, rid) != 0)
                        rc = TXN_ERR;
                }
            }
        }

        if (rc == TXN_NOT_FOUND || rc == TXN_ERR || rc == TXN_NO_MEM) {
            record_abort(result, abort_reason_from_rc((txn_err_t)rc),
                         (txn_err_t)rc, cur_op, o);
            maybe_log_abort(txn_id, result);
            txn_abort(txn);
            return 0;
        }
    }

    {
        txn_err_t crv = txn_commit(txn);
        if (crv == TXN_OK) {
            unsigned i;
            for (i = 0; i < ctx->pending_len; i++) {
                uint64_t rid = ctx->pending_deletes[i];

                live_pool_remove(ctx->live_pool, &ctx->live_pool_n, rid);
                (void)mark_deleted(&ctx->deleted_flags, &ctx->deleted_cap, rid);
            }
            result->committed = 1;
        } else {
            record_abort(result, TXN_ABORT_COMMIT, crv, 0, 0);
            maybe_log_abort(txn_id, result);
        }
    }
    return 0;
}

static void *
workload_client_thread(void *arg)
{
    workload_client_arg_t carg = *(workload_client_arg_t *)arg;
    workload_pool_t *pool = carg.pool;
    txn_workload_ctx_t ctx;
    txn_workload_result_t one;

    free(arg);
    txn_workload_ctx_init(&ctx);

    for (;;) {
        uint64_t txn_id =
            atomic_fetch_add_explicit(&pool->next_txn_id, 1, memory_order_relaxed);
        if (txn_id >= pool->txn_limit)
            break;

        if (txn_run_workload_txn(pool->relation, pool->params, txn_id,
                                     &ctx, &one) != 0)
            continue;

        if (one.committed) {
            pthread_mutex_lock(pool->stats_mu);
            pool->stats->committed_txns++;
            pool->stats->committed_ops += one.nops;
            pthread_mutex_unlock(pool->stats_mu);
        } else {
            pthread_mutex_lock(pool->stats_mu);
            stats_add_abort(pool->stats, one.abort_reason);
            pthread_mutex_unlock(pool->stats_mu);
        }
    }

    txn_workload_ctx_fini(&ctx);
    return NULL;
}

int
run_txn_workload(relation_t *relation,
                     const txn_workload_params_t *params, uint32_t n_clients,
                     txn_workload_stats_t *stats)
{
    txn_workload_stats_t stats_local;
    pthread_mutex_t stats_mu;
    workload_pool_t pool;
    uint32_t nthreads;
    uint32_t i;
    pthread_t *tid = NULL;
    pthread_attr_t attr;
    cpu_set_t set;

    if (!relation || !params || !relation->txn_state)
        return -1;

    memset(&stats_local, 0, sizeof(stats_local));
    pthread_mutex_init(&stats_mu, NULL);

    nthreads = n_clients ? n_clients : 1u;
    if (nthreads > 1 && params->txn_count < (uint64_t)nthreads)
        nthreads = (uint32_t)params->txn_count;
    if (nthreads < 1)
        nthreads = 1;

    pool.relation = relation;
    pool.params = params;
    atomic_init(&pool.next_txn_id, 0);
    pool.txn_limit = params->txn_count;
    pool.stats = &stats_local;
    pool.stats_mu = &stats_mu;

    tid = (pthread_t *)malloc((size_t)nthreads * sizeof(*tid));
    if (!tid) {
        pthread_mutex_destroy(&stats_mu);
        return -1;
    }

    pthread_attr_init(&attr);

    for (i = 0; i < nthreads; i++) {
        workload_client_arg_t *arg = (workload_client_arg_t *)malloc(sizeof(*arg));
        if (!arg) {
            uint32_t j;
            for (j = 0; j < i; j++)
                pthread_join(tid[j], NULL);
            free(tid);
            pthread_attr_destroy(&attr);
            pthread_mutex_destroy(&stats_mu);
            return -1;
        }
        arg->pool = &pool;

        CPU_ZERO(&set);
        CPU_SET(get_cpu_id((int)i), &set);
        pthread_attr_setaffinity_np(&attr, sizeof(cpu_set_t), &set);

        if (pthread_create(&tid[i], &attr, workload_client_thread, arg) != 0) {
            free(arg);
            {
                uint32_t j;
                for (j = 0; j < i; j++)
                    pthread_join(tid[j], NULL);
            }
            free(tid);
            pthread_attr_destroy(&attr);
            pthread_mutex_destroy(&stats_mu);
            return -1;
        }
    }

    for (i = 0; i < nthreads; i++)
        pthread_join(tid[i], NULL);

    pthread_attr_destroy(&attr);
    free(tid);

    txn_workload_print_abort_summary(&stats_local);

    if (stats)
        *stats = stats_local;

    pthread_mutex_destroy(&stats_mu);
    return 0;
}

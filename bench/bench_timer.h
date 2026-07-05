/**
 * @file bench_timer.h
 * @brief Monotonic timers for htap-core benchmarks.
 */
#ifndef HTAP_BENCH_TIMER_H
#define HTAP_BENCH_TIMER_H

#include <stdint.h>
#include <time.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct bench_timer_t {
    struct timespec start;
} bench_timer_t;

void bench_start(bench_timer_t *t);
double bench_elapsed_sec(const bench_timer_t *t);
double bench_elapsed_ms(const bench_timer_t *t);
double bench_now_sec(void);

/** In-place insertion sort; returns median milliseconds. */
double bench_median_ms(double *samples, unsigned n);

void bench_print_line(const char *label, double ms, uint64_t num_tuples,
                      unsigned iters);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_BENCH_TIMER_H */

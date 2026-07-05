/**
 * @file bench_timer.c
 */
#define _POSIX_C_SOURCE 199309L

#include "bench_timer.h"

#include <stdio.h>
#include <time.h>

void
bench_start(bench_timer_t *t)
{
    clock_gettime(CLOCK_MONOTONIC, &t->start);
}

double
bench_elapsed_sec(const bench_timer_t *t)
{
    struct timespec end;

    clock_gettime(CLOCK_MONOTONIC, &end);
    return (double)(end.tv_sec - t->start.tv_sec) +
           (double)(end.tv_nsec - t->start.tv_nsec) / 1e9;
}

double
bench_elapsed_ms(const bench_timer_t *t)
{
    return bench_elapsed_sec(t) * 1000.0;
}

double
bench_now_sec(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

double
bench_median_ms(double *samples, unsigned n)
{
    unsigned i;
    unsigned j;

    if (n == 0)
        return 0.0;

    for (i = 1; i < n; i++) {
        double v = samples[i];
        j = i;
        while (j > 0 && samples[j - 1] > v) {
            samples[j] = samples[j - 1];
            j--;
        }
        samples[j] = v;
    }
    if (n % 2)
        return samples[n / 2];
    return 0.5 * (samples[n / 2 - 1] + samples[n / 2]);
}

void
bench_print_line(const char *label, double ms, uint64_t num_tuples,
                 unsigned iters)
{
    double sec = ms / 1000.0;
    double tps = (sec > 0.0) ? (double)num_tuples / sec : 0.0;

    if (iters > 1)
        printf("  %-16s %10.3f ms  %10.2f M tuples/s  (%u runs, best)\n",
               label, ms, tps / 1e6, iters);
    else
        printf("  %-16s %10.3f ms  %10.2f M tuples/s\n", label, ms,
               tps / 1e6);
}

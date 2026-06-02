/**
 * @file cpu_mapping.c
 * @brief CPU mapping for parallel generator threads (NUMA helpers omitted).
 *
 * Derived from multicore-hashjoins/src/cpu_mapping.c
 */
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include "cpu_mapping.h"

#define MAX_NODES 512

static int inited = 0;
static int max_cpus;
static int node_mapping[MAX_NODES];

static int
init_mappings_from_file(void)
{
    FILE *cfg;
    int i;

    cfg = fopen(CUSTOM_CPU_MAPPING, "r");
    if (cfg != NULL) {
        if (fscanf(cfg, "%d", &max_cpus) <= 0) {
            perror("Could not parse cpu-mapping file");
        }

        for (i = 0; i < max_cpus; i++) {
            if (fscanf(cfg, "%d", &node_mapping[i]) <= 0) {
                perror("Could not parse cpu-mapping file");
            }
        }

        fclose(cfg);
        return 1;
    }

    return 0;
}

static void
init_mappings(void)
{
    if (init_mappings_from_file() == 0) {
        int i;

        max_cpus = (int)sysconf(_SC_NPROCESSORS_ONLN);
        for (i = 0; i < max_cpus; i++)
            node_mapping[i] = i;
    }
}

int
get_cpu_id(int thread_id)
{
    if (!inited) {
        init_mappings();
        inited = 1;
    }

    return node_mapping[thread_id % max_cpus];
}

/**
 * @file cpu_mapping.h
 * @brief Logical-to-physical CPU mapping for parallel data generation.
 *
 * Derived from multicore-hashjoins/src/cpu_mapping.h
 */
#ifndef HTAP_CPU_MAPPING_H
#define HTAP_CPU_MAPPING_H

#ifndef CUSTOM_CPU_MAPPING
#define CUSTOM_CPU_MAPPING "cpu-mapping.txt"
#endif

int get_cpu_id(int thread_id);

#endif /* HTAP_CPU_MAPPING_H */

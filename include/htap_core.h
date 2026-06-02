/**
 * @file htap_core.h
 * @brief Shared utilities for htap-core data generation.
 */
#ifndef HTAP_CORE_H
#define HTAP_CORE_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

void seed_generator(unsigned int seed);

/** Cache-line aligned allocation. Returns NULL on failure. */
void *htap_alloc_aligned(size_t size);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_CORE_H */

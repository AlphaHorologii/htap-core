/**
 * @file htap_config.h
 * @brief Build-time options for htap-core data generator.
 *
 * Derived from multicore-hashjoins prj_params.h (relation padding only).
 */
#ifndef HTAP_CONFIG_H
#define HTAP_CONFIG_H

#ifndef CACHE_LINE_SIZE
#define CACHE_LINE_SIZE 64
#endif

/**
 * Extra bytes appended to relation allocations (radix-join padding in the
 * original benchmark). Default 0 for standalone / other projects.
 */
#ifndef HTAP_RELATION_PADDING
#define HTAP_RELATION_PADDING 0
#endif

#define RELATION_PADDING HTAP_RELATION_PADDING

#endif /* HTAP_CONFIG_H */

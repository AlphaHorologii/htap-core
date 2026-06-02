/**
 * @file genzipf.h
 * @brief Zipf-distributed key generation.
 */
#ifndef HTAP_GENZIPF_H
#define HTAP_GENZIPF_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Fill @a output[0..stream_size-1] with keys in [1, alphabet_size], Zipf-skewed.
 * @a output must point to at least stream_size int32_t elements.
 * Returns 0 on success, -1 on invalid arguments.
 */
int gen_zipf_i32(unsigned int stream_size, unsigned int alphabet_size,
                 double zipf_factor, int32_t *output);

#ifdef __cplusplus
}
#endif

#endif /* HTAP_GENZIPF_H */

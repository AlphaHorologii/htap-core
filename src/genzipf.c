/**
 * @file genzipf.c
 */
#include <assert.h>
#include <stdlib.h>
#include <math.h>
#include <stdint.h>

#include "genzipf.h"

static uint32_t *
gen_alphabet(unsigned int size)
{
    uint32_t *alphabet;

    alphabet = (uint32_t *)malloc(size * sizeof(*alphabet));
    if (!alphabet)
        return NULL;

    for (unsigned int i = 0; i < size; i++)
        alphabet[i] = i + 1;

    for (unsigned int i = size - 1; i > 0; i--) {
        unsigned int k = (unsigned int)((unsigned long)i * rand() / RAND_MAX);
        uint32_t tmp;

        tmp = alphabet[i];
        alphabet[i] = alphabet[k];
        alphabet[k] = tmp;
    }

    return alphabet;
}

static double *
gen_zipf_lut(double zipf_factor, unsigned int alphabet_size)
{
    double scaling_factor = 0.0;
    double sum = 0.0;
    double *lut;

    lut = (double *)malloc(alphabet_size * sizeof(*lut));
    if (!lut)
        return NULL;

    for (unsigned int i = 1; i <= alphabet_size; i++)
        scaling_factor += 1.0 / pow(i, zipf_factor);

    for (unsigned int i = 1; i <= alphabet_size; i++) {
        sum += 1.0 / pow(i, zipf_factor);
        lut[i - 1] = sum / scaling_factor;
    }

    return lut;
}

int
gen_zipf_i32(unsigned int stream_size, unsigned int alphabet_size,
             double zipf_factor, int32_t *output)
{
    uint32_t *alphabet;
    double *lut;
    unsigned int i;

    if (!output || stream_size == 0 || alphabet_size == 0 || zipf_factor <= 0.0)
        return -1;

    alphabet = gen_alphabet(alphabet_size);
    lut = gen_zipf_lut(zipf_factor, alphabet_size);
    if (!alphabet || !lut) {
        free(alphabet);
        free(lut);
        return -1;
    }

    for (i = 0; i < stream_size; i++) {
        double r = ((double)rand()) / RAND_MAX;
        unsigned int left = 0;
        unsigned int right = alphabet_size - 1;
        unsigned int pos;

        if (lut[0] >= r)
            pos = 0;
        else {
            while (right - left > 1) {
                unsigned int m = (left + right) / 2;
                if (lut[m] < r)
                    left = m;
                else
                    right = m;
            }
            pos = right;
        }

        output[i] = (int32_t)alphabet[pos];
    }

    free(lut);
    free(alphabet);
    return 0;
}

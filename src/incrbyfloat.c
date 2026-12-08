#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>

#define MAX_LONG_DOUBLE_CHARS (5 * 1024)
#define HLL_REGISTER_COUNT 16384
#define HLL_Q 50

static long double hll_sigma(long double value) {
    if (value == 1.0L) {
        return HUGE_VALL;
    }
    long double y = 1.0L;
    long double z = value;
    for (;;) {
        value *= value;
        long double previous = z;
        z += value * y;
        y += y;
        if (previous == z) {
            return z;
        }
    }
}

static long double hll_tau(long double value) {
    if (value == 0.0L || value == 1.0L) {
        return 0.0L;
    }
    long double y = 1.0L;
    long double z = 1.0L - value;
    for (;;) {
        value = sqrtl(value);
        long double previous = z;
        y *= 0.5L;
        long double delta = 1.0L - value;
        z -= delta * delta * y;
        if (previous == z) {
            return z / 3.0L;
        }
    }
}

uint64_t rhcs_hll_estimate(const uint32_t *histogram) {
    const long double registers = HLL_REGISTER_COUNT;
    long double z = registers *
                    hll_tau((registers - histogram[HLL_Q + 1]) / registers);
    for (int index = HLL_Q; index >= 1; index--) {
        z += histogram[index];
        z *= 0.5L;
    }
    z += registers * hll_sigma(histogram[0] / registers);
    const long double alpha = 0.721347520444481703680L;
    const long double estimate = alpha * registers * registers / z;
    return (uint64_t)(estimate + 0.5L);
}

static int parse_long_double(const unsigned char *input, size_t input_len, long double *value) {
    char buffer[MAX_LONG_DOUBLE_CHARS];
    char *end;

    if (input_len == 0 || input_len >= sizeof(buffer)) {
        return 0;
    }
    memcpy(buffer, input, input_len);
    buffer[input_len] = '\0';
    errno = 0;
    *value = strtold(buffer, &end);
    if (isspace((unsigned char)buffer[0]) || end[0] != '\0' ||
        (size_t)(end - buffer) != input_len ||
        (errno == ERANGE &&
         (*value == HUGE_VALL || *value == -HUGE_VALL || fpclassify(*value) == FP_ZERO)) ||
        errno == EINVAL || isnan(*value)) {
        return 0;
    }
    return 1;
}

int rhcs_incrbyfloat(const unsigned char *current, size_t current_len,
                     const unsigned char *increment, size_t increment_len,
                     unsigned char *output, size_t output_capacity,
                     size_t *output_len) {
    long double current_value;
    long double increment_value;
    long double value;
    char *decimal;
    int formatted_len;

    if (!parse_long_double(current, current_len, &current_value) ||
        !parse_long_double(increment, increment_len, &increment_value)) {
        return 1;
    }
    value = current_value + increment_value;
    if (isnan(value) || isinf(value)) {
        return 2;
    }
    formatted_len = snprintf((char *)output, output_capacity, "%.17Lf", value);
    if (formatted_len < 0 || (size_t)formatted_len >= output_capacity) {
        return 3;
    }
    *output_len = (size_t)formatted_len;
    decimal = strchr((char *)output, '.');
    if (decimal != NULL) {
        while (*output_len > (size_t)(decimal - (char *)output) &&
               output[*output_len - 1] == '0') {
            output[--*output_len] = '\0';
        }
        if (*output_len > 0 && output[*output_len - 1] == '.') {
            output[--*output_len] = '\0';
        }
    }
    if (*output_len == 2 && output[0] == '-' && output[1] == '0') {
        output[0] = '0';
        output[1] = '\0';
        *output_len = 1;
    }
    return 0;
}

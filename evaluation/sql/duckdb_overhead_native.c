/* Diagnostic calibration only. Generic x86-64 build; no libc or DuckDB calls. */
#include <stdint.h>

uint64_t sebs_arithmetic(uint64_t steps, uint64_t seed) {
    uint64_t x = seed;
    for (uint64_t i = 0; i < steps; ++i) {
        x = x * UINT64_C(6364136223846793005) + UINT64_C(1442695040888963407);
        x ^= x >> 29;
    }
    return x;
}

uint64_t sebs_division(uint64_t steps, uint64_t seed, uint64_t divisor) {
    if (!divisor) return 0;
    uint64_t x = seed;
    for (uint64_t i = 0; i < steps; ++i)
        x = x / divisor + (i ^ seed) * UINT64_C(6364136223846793005);
    return x;
}

uint64_t sebs_fill(uint64_t *data, uint64_t count) {
    if (!data || !count || (count & (count - 1))) return 0;
    for (uint64_t i = 0; i < count; ++i)
        data[i] = (i * UINT64_C(1664525) + UINT64_C(1013904223)) & (count - 1);
    return count;
}

uint64_t sebs_chase(const uint64_t *data, uint64_t count, uint64_t steps, uint64_t start) {
    if (!data || !count || (count & (count - 1))) return 0;
    uint64_t x = start & (count - 1);
    for (uint64_t i = 0; i < steps; ++i) x = data[x];
    return x;
}

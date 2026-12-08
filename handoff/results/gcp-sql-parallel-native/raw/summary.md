| Query | Mode | Workers | Valid | Mean s | Speedup | GB-s/query | Relative compute | Compute efficiency | Warm/cold/unknown runs |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| q6 | single | 1 | 3/3 | 8.784 | 1.00 | 25.752 | 1.00 | 1.00 | 2/1/0 |
| q6 | parallel | 1 | 3/3 | 7.749 | 1.13 | 22.815 | 0.89 | 1.28 | 3/0/0 |
| q6 | parallel | 2 | 3/3 | 5.779 | 1.52 | 26.144 | 1.02 | 1.50 | 2/1/0 |
| q6 | parallel | 4 | 3/3 | 4.204 | 2.09 | 35.152 | 1.37 | 1.53 | 2/1/0 |
| q6 | parallel | 8 | 3/3 | 3.003 | 2.93 | 39.167 | 1.52 | 1.92 | 2/1/0 |
| q6 | parallel | 16 | 3/3 | 3.979 | 2.21 | 78.627 | 3.05 | 0.72 | 2/1/0 |
| q6 | parallel | 32 | 3/3 | 4.352 | 2.02 | 99.288 | 3.86 | 0.52 | 2/1/0 |
| q1 | single | 1 | 3/3 | 8.966 | 1.00 | 26.340 | 1.00 | 1.00 | 3/0/0 |
| q1 | parallel | 1 | 3/3 | 9.011 | 1.00 | 26.535 | 1.01 | 0.99 | 3/0/0 |
| q1 | parallel | 2 | 3/3 | 5.071 | 1.77 | 27.710 | 1.05 | 1.68 | 3/0/0 |
| q1 | parallel | 4 | 3/3 | 6.216 | 1.44 | 32.215 | 1.22 | 1.18 | 3/0/0 |
| q1 | parallel | 8 | 3/3 | 3.087 | 2.90 | 40.635 | 1.54 | 1.88 | 2/1/0 |
| q1 | parallel | 16 | 3/3 | 3.062 | 2.93 | 56.988 | 2.16 | 1.35 | 2/1/0 |
| q1 | parallel | 32 | 3/3 | 4.287 | 2.09 | 104.967 | 3.99 | 0.52 | 1/2/0 |
| q12 | single | 1 | 3/3 | 19.846 | 1.00 | 58.260 | 1.00 | 1.00 | 3/0/0 |
| q12 | parallel | 1 | 3/3 | 24.468 | 0.81 | 71.969 | 1.24 | 0.66 | 3/0/0 |
| q12 | parallel | 2 | 3/3 | 13.909 | 1.43 | 78.333 | 1.34 | 1.06 | 3/0/0 |
| q12 | parallel | 4 | 3/3 | 9.797 | 2.03 | 98.015 | 1.68 | 1.20 | 3/0/0 |
| q12 | parallel | 8 | 3/3 | 7.284 | 2.72 | 131.992 | 2.27 | 1.20 | 3/0/0 |
| q12 | parallel | 16 | 3/3 | 11.594 | 1.71 | 234.119 | 4.02 | 0.43 | 0/3/0 |
| q12 | parallel | 32 | 3/3 | 15.087 | 1.32 | 522.777 | 8.97 | 0.15 | 0/3/0 |

Warm-only comparisons (a run is warm only when every task is known warm):

| Query | Mode | Workers | Warm runs | Mean s | Speedup | GB-s/query | Compute efficiency |
|---|---|---:|---:|---:|---:|---:|---:|
| q6 | single | 1 | 2/2 | 7.196 | 1.00 | 21.150 | 1.00 |
| q6 | parallel | 1 | 3/3 | 7.749 | 0.93 | 22.815 | 0.86 |
| q6 | parallel | 2 | 2/2 | 4.615 | 1.56 | 25.116 | 1.31 |
| q6 | parallel | 4 | 2/2 | 3.503 | 2.05 | 33.194 | 1.31 |
| q6 | parallel | 8 | 2/2 | 2.151 | 3.35 | 35.691 | 1.98 |
| q6 | parallel | 16 | 2/2 | 2.374 | 3.03 | 60.659 | 1.06 |
| q6 | parallel | 32 | 2/2 | 2.437 | 2.95 | 87.978 | 0.71 |
| q1 | single | 1 | 3/3 | 8.966 | 1.00 | 26.340 | 1.00 |
| q1 | parallel | 1 | 3/3 | 9.011 | 1.00 | 26.535 | 0.99 |
| q1 | parallel | 2 | 3/3 | 5.071 | 1.77 | 27.710 | 1.68 |
| q1 | parallel | 4 | 3/3 | 6.216 | 1.44 | 32.215 | 1.18 |
| q1 | parallel | 8 | 2/2 | 2.429 | 3.69 | 38.334 | 2.54 |
| q1 | parallel | 16 | 2/2 | 1.967 | 4.56 | 53.903 | 2.23 |
| q1 | parallel | 32 | 1/1 | 3.913 | 2.29 | 96.644 | 0.62 |
| q12 | single | 1 | 3/3 | 19.846 | 1.00 | 58.260 | 1.00 |
| q12 | parallel | 1 | 3/3 | 24.468 | 0.81 | 71.969 | 0.66 |
| q12 | parallel | 2 | 3/3 | 13.909 | 1.43 | 78.333 | 1.06 |
| q12 | parallel | 4 | 3/3 | 9.797 | 2.03 | 98.015 | 1.20 |
| q12 | parallel | 8 | 3/3 | 7.284 | 2.72 | 131.992 | 1.20 |
| q12 | parallel | 16 | 0/0 | n/a | n/a | n/a | n/a |
| q12 | parallel | 32 | 0/0 | n/a | n/a | n/a | n/a |

Compute efficiency = speedup / relative billed GB-seconds per query; higher is better, baseline=1. This is a latency-compute tradeoff score, not a percentage cost saving or total dollar cost. S3, invocation charges, storage and coordinator costs are excluded. Cold means at least one task reported cold; it does not mean all tasks were cold. Incomplete billing/invalid runs do not yield compute efficiency. Cold-start classification does not establish identical data-cache conditions.

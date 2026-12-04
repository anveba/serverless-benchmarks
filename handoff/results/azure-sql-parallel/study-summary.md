# Azure distributed DuckDB study — completed

69 configurations; 207/207 primary answers valid. All 69 Blob request diagnostics and 21 native Function cost cells reconciled. Both owned cloud groups are verified removed.

## Lowest observed primary means

Three samples per cell; these are descriptive minima, not proven optimal settings. Function costs use separate three-observation billing cohorts; Blob charges use separate diagnostics. VM charges prorate selected capacity including disks/IP. Driver, full idle uptime, retention, network and logs are excluded.

| Query | System | Mode | Workers / profile | Mean s | Modeled backend + Blob USD/query |
|---|---|---|---|---:|---:|
| q6 | functions | parallel | 32 / native-2-thread | 1.107 | 0.0032783 |
| q6 | vm | parallel | 16 / native-2-thread | 0.663 | 0.0009411 |
| q6 | vertical16 | single | 1 / aggregate-eight-t16 | 0.537 | 0.0005725 |
| q6 | vertical32 | single | 1 / aggregate-eight-t32 | 0.422 | 0.0006414 |
| q1 | functions | parallel | 16 / native-2-thread | 0.874 | 0.0019520 |
| q1 | vm | parallel | 16 / native-2-thread | 0.642 | 0.0007335 |
| q1 | vertical16 | single | 1 / aggregate-eight-t16 | 0.551 | 0.0003791 |
| q1 | vertical32 | single | 1 / aggregate-eight-t32 | 0.454 | 0.0004595 |
| q12 | functions | parallel | 8 / native-2-thread | 2.243 | 0.0045633 |
| q12 | vm | parallel | 8 / native-2-thread | 1.799 | 0.0024717 |
| q12 | vertical16 | single | 1 / aggregate-eight-t16 | 0.660 | 0.0011101 |
| q12 | vertical32 | single | 1 / aggregate-eight-t32 | 0.569 | 0.0012184 |

Azure differs from AWS in Function allocation (4 GB versus 3008 MiB), approved regenerated Parquet bytes, platform hardware/storage/transport, and the 16-VM physical-worker cap. Functions and one-VM thread sweeps reach 32. No equal-resource or universal cache equivalence is claimed.

See complete-cost-report.md, aws-comparison.md, the JSON/CSV files and standalone figures for every configuration and scope limitation.

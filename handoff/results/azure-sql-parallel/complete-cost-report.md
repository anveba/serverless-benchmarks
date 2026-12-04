# Azure SF10 comparison

Measured primary latencies and separately evidenced, modeled query cost subtotals

| System | Query | Mode | Workers / threads | Mean s | Speedup | Backend USD | Blob USD | Modeled subtotal USD | Relative subtotal | Speedup / relative subtotal |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| functions | q6 | single | 1 | 4.564 | 1.00 | 0.0003159 | 0.0004484 | 0.0007643 | 1.00 | 1.00 |
| functions | q6 | parallel | 1 | 4.044 | 1.13 | 0.0004376 | 0.0004570 | 0.0008946 | 1.17 | 0.96 |
| functions | q6 | parallel | 2 | 1.623 | 2.81 | 0.0004761 | 0.0004664 | 0.0009425 | 1.23 | 2.28 |
| functions | q6 | parallel | 4 | 2.904 | 1.57 | 0.0006156 | 0.0004844 | 0.0011000 | 1.44 | 1.09 |
| functions | q6 | parallel | 8 | 1.964 | 2.32 | 0.0008495 | 0.0005204 | 0.0013699 | 1.79 | 1.30 |
| functions | q6 | parallel | 16 | 1.581 | 2.89 | 0.0013900 | 0.0005924 | 0.0019824 | 2.59 | 1.11 |
| functions | q6 | parallel | 32 | 1.107 | 4.12 | 0.0025543 | 0.0007240 | 0.0032783 | 4.29 | 0.96 |
| functions | q1 | single | 1 | 2.822 | 1.00 | 0.0003817 | 0.0002516 | 0.0006333 | 1.00 | 1.00 |
| functions | q1 | parallel | 1 | 2.893 | 0.98 | 0.0005069 | 0.0002602 | 0.0007671 | 1.21 | 0.81 |
| functions | q1 | parallel | 2 | 1.479 | 1.91 | 0.0005420 | 0.0002696 | 0.0008116 | 1.28 | 1.49 |
| functions | q1 | parallel | 4 | 1.117 | 2.53 | 0.0006399 | 0.0002876 | 0.0009275 | 1.46 | 1.72 |
| functions | q1 | parallel | 8 | 0.939 | 3.01 | 0.0010055 | 0.0003236 | 0.0013291 | 2.10 | 1.43 |
| functions | q1 | parallel | 16 | 0.874 | 3.23 | 0.0015564 | 0.0003956 | 0.0019520 | 3.08 | 1.05 |
| functions | q1 | parallel | 32 | 1.209 | 2.33 | 0.0027207 | 0.0005272 | 0.0032479 | 5.13 | 0.46 |
| functions | q12 | single | 1 | 4.373 | 1.00 | 0.0005135 | 0.0009576 | 0.0014711 | 1.00 | 1.00 |
| functions | q12 | parallel | 1 | 5.247 | 0.83 | 0.0008856 | 0.0010342 | 0.0019198 | 1.31 | 0.64 |
| functions | q12 | parallel | 2 | 3.264 | 1.34 | 0.0009839 | 0.0010912 | 0.0020751 | 1.41 | 0.95 |
| functions | q12 | parallel | 4 | 2.322 | 1.88 | 0.0015791 | 0.0012876 | 0.0028667 | 1.95 | 0.97 |
| functions | q12 | parallel | 8 | 2.243 | 1.95 | 0.0025649 | 0.0019984 | 0.0045633 | 3.10 | 0.63 |
| functions | q12 | parallel | 16 | 2.296 | 1.90 | 0.0039861 | 0.0039780 | 0.0079641 | 5.41 | 0.35 |
| functions | q12 | parallel | 32 | 3.992 | 1.10 | 0.0066405 | 0.0105576 | 0.0171981 | 11.69 | 0.09 |
| vm | q6 | single | 1 | 2.668 | 1.00 | 0.0000877 | 0.0004484 | 0.0005361 | 1.00 | 1.00 |
| vm | q6 | parallel | 1 | 2.355 | 1.13 | 0.0000774 | 0.0004570 | 0.0005344 | 1.00 | 1.14 |
| vm | q6 | parallel | 2 | 1.794 | 1.49 | 0.0001180 | 0.0004664 | 0.0005844 | 1.09 | 1.36 |
| vm | q6 | parallel | 4 | 1.432 | 1.86 | 0.0001883 | 0.0004844 | 0.0006727 | 1.25 | 1.48 |
| vm | q6 | parallel | 8 | 1.287 | 2.07 | 0.0003385 | 0.0005204 | 0.0008589 | 1.60 | 1.29 |
| vm | q6 | parallel | 16 | 0.663 | 4.03 | 0.0003487 | 0.0005924 | 0.0009411 | 1.76 | 2.29 |
| vm | q1 | single | 1 | 2.947 | 1.00 | 0.0000969 | 0.0002516 | 0.0003485 | 1.00 | 1.00 |
| vm | q1 | parallel | 1 | 2.954 | 1.00 | 0.0000971 | 0.0002602 | 0.0003573 | 1.03 | 0.97 |
| vm | q1 | parallel | 2 | 1.626 | 1.81 | 0.0001069 | 0.0002696 | 0.0003765 | 1.08 | 1.68 |
| vm | q1 | parallel | 4 | 1.036 | 2.85 | 0.0001362 | 0.0002876 | 0.0004238 | 1.22 | 2.34 |
| vm | q1 | parallel | 8 | 0.716 | 4.12 | 0.0001883 | 0.0003236 | 0.0005119 | 1.47 | 2.80 |
| vm | q1 | parallel | 16 | 0.642 | 4.59 | 0.0003379 | 0.0003956 | 0.0007335 | 2.10 | 2.18 |
| vm | q12 | single | 1 | 2.602 | 1.00 | 0.0000856 | 0.0009576 | 0.0010432 | 1.00 | 1.00 |
| vm | q12 | parallel | 1 | 5.433 | 0.48 | 0.0001786 | 0.0010334 | 0.0012120 | 1.16 | 0.41 |
| vm | q12 | parallel | 2 | 3.212 | 0.81 | 0.0002112 | 0.0010920 | 0.0013032 | 1.25 | 0.65 |
| vm | q12 | parallel | 4 | 2.361 | 1.10 | 0.0003105 | 0.0012876 | 0.0015981 | 1.53 | 0.72 |
| vm | q12 | parallel | 8 | 1.799 | 1.45 | 0.0004733 | 0.0019984 | 0.0024717 | 2.37 | 0.61 |
| vm | q12 | parallel | 16 | 4.921 | 0.53 | 0.0025889 | 0.0039780 | 0.0065669 | 6.30 | 0.08 |
| vertical16 | q6 | single | 2 | 1.545 | 1.00 | 0.0003573 | 0.0004484 | 0.0008057 | 1.00 | 1.00 |
| vertical16 | q1 | single | 2 | 2.120 | 1.00 | 0.0004903 | 0.0002516 | 0.0007419 | 1.00 | 1.00 |
| vertical16 | q12 | single | 2 | 2.081 | 1.00 | 0.0004810 | 0.0009576 | 0.0014386 | 1.00 | 1.00 |
| vertical16 | q6 | single | 2 | 1.599 | 1.00 | 0.0003696 | 0.0004484 | 0.0008180 | 1.00 | 1.00 |
| vertical16 | q6 | single | 4 | 0.817 | 1.96 | 0.0001888 | 0.0004484 | 0.0006372 | 0.78 | 2.51 |
| vertical16 | q6 | single | 8 | 0.624 | 2.56 | 0.0001443 | 0.0004484 | 0.0005927 | 0.72 | 3.54 |
| vertical16 | q6 | single | 16 | 0.537 | 2.98 | 0.0001241 | 0.0004484 | 0.0005725 | 0.70 | 4.25 |
| vertical16 | q1 | single | 2 | 2.055 | 1.00 | 0.0004750 | 0.0002516 | 0.0007266 | 1.00 | 1.00 |
| vertical16 | q1 | single | 4 | 1.134 | 1.81 | 0.0002621 | 0.0002516 | 0.0005137 | 0.71 | 2.56 |
| vertical16 | q1 | single | 8 | 0.670 | 3.06 | 0.0001550 | 0.0002516 | 0.0004066 | 0.56 | 5.48 |
| vertical16 | q1 | single | 16 | 0.551 | 3.73 | 0.0001275 | 0.0002516 | 0.0003791 | 0.52 | 7.14 |
| vertical16 | q12 | single | 2 | 2.158 | 1.00 | 0.0004990 | 0.0009576 | 0.0014566 | 1.00 | 1.00 |
| vertical16 | q12 | single | 4 | 1.119 | 1.93 | 0.0002587 | 0.0009576 | 0.0012163 | 0.84 | 2.31 |
| vertical16 | q12 | single | 8 | 0.813 | 2.65 | 0.0001880 | 0.0009576 | 0.0011456 | 0.79 | 3.37 |
| vertical16 | q12 | single | 16 | 0.660 | 3.27 | 0.0001525 | 0.0009576 | 0.0011101 | 0.76 | 4.29 |
| vertical32 | q6 | single | 2 | 1.485 | 1.00 | 0.0006801 | 0.0004484 | 0.0011285 | 1.00 | 1.00 |
| vertical32 | q6 | single | 4 | 0.719 | 2.07 | 0.0003293 | 0.0004484 | 0.0007777 | 0.69 | 3.00 |
| vertical32 | q6 | single | 8 | 0.554 | 2.68 | 0.0002536 | 0.0004484 | 0.0007020 | 0.62 | 4.31 |
| vertical32 | q6 | single | 16 | 0.481 | 3.09 | 0.0002204 | 0.0004484 | 0.0006688 | 0.59 | 5.21 |
| vertical32 | q6 | single | 32 | 0.422 | 3.52 | 0.0001930 | 0.0004484 | 0.0006414 | 0.57 | 6.20 |
| vertical32 | q1 | single | 2 | 1.735 | 1.00 | 0.0007944 | 0.0002516 | 0.0010460 | 1.00 | 1.00 |
| vertical32 | q1 | single | 4 | 1.064 | 1.63 | 0.0004872 | 0.0002516 | 0.0007388 | 0.71 | 2.31 |
| vertical32 | q1 | single | 8 | 0.641 | 2.71 | 0.0002934 | 0.0002516 | 0.0005450 | 0.52 | 5.20 |
| vertical32 | q1 | single | 16 | 0.525 | 3.30 | 0.0002406 | 0.0002516 | 0.0004922 | 0.47 | 7.02 |
| vertical32 | q1 | single | 32 | 0.454 | 3.82 | 0.0002079 | 0.0002516 | 0.0004595 | 0.44 | 8.70 |
| vertical32 | q12 | single | 2 | 1.913 | 1.00 | 0.0008760 | 0.0009576 | 0.0018336 | 1.00 | 1.00 |
| vertical32 | q12 | single | 4 | 1.168 | 1.64 | 0.0005349 | 0.0009576 | 0.0014925 | 0.81 | 2.01 |
| vertical32 | q12 | single | 8 | 0.727 | 2.63 | 0.0003330 | 0.0009576 | 0.0012906 | 0.70 | 3.74 |
| vertical32 | q12 | single | 16 | 0.611 | 3.13 | 0.0002796 | 0.0009576 | 0.0012372 | 0.67 | 4.64 |
| vertical32 | q12 | single | 32 | 0.569 | 3.36 | 0.0002608 | 0.0009576 | 0.0012184 | 0.66 | 5.06 |

## Warm/steady latency subsets

These exclude process cold/first-use observations; they do not establish identical data-cache state. No warm-only native cost is inferred.

| System | Query | Mode | Workers / profile | n | Mean s |
|---|---|---|---|---:|---:|
| functions | q6 | single | 1 / native-2-thread | 2 | 1.820 |
| functions | q6 | parallel | 1 / native-2-thread | 2 | 2.152 |
| functions | q6 | parallel | 2 / native-2-thread | 3 | 1.623 |
| functions | q6 | parallel | 4 / native-2-thread | 2 | 1.036 |
| functions | q6 | parallel | 8 / native-2-thread | 2 | 0.726 |
| functions | q6 | parallel | 16 / native-2-thread | 2 | 0.705 |
| functions | q6 | parallel | 32 / native-2-thread | 2 | 0.899 |
| functions | q1 | single | 1 / native-2-thread | 3 | 2.822 |
| functions | q1 | parallel | 1 / native-2-thread | 3 | 2.893 |
| functions | q1 | parallel | 2 / native-2-thread | 3 | 1.479 |
| functions | q1 | parallel | 4 / native-2-thread | 2 | 1.056 |
| functions | q1 | parallel | 8 / native-2-thread | 2 | 0.903 |
| functions | q1 | parallel | 16 / native-2-thread | 2 | 0.806 |
| functions | q1 | parallel | 32 / native-2-thread | 2 | 1.007 |
| functions | q12 | single | 1 / native-2-thread | 3 | 4.373 |
| functions | q12 | parallel | 1 / native-2-thread | 3 | 5.247 |
| functions | q12 | parallel | 2 / native-2-thread | 2 | 3.159 |
| functions | q12 | parallel | 4 / native-2-thread | 3 | 2.322 |
| functions | q12 | parallel | 8 / native-2-thread | 2 | 2.152 |
| functions | q12 | parallel | 16 / native-2-thread | 2 | 2.127 |
| functions | q12 | parallel | 32 / native-2-thread | 2 | 4.078 |
| vm | q6 | single | 1 / native-2-thread | 2 | 2.094 |
| vm | q6 | parallel | 1 / native-2-thread | 3 | 2.355 |
| vm | q6 | parallel | 2 / native-2-thread | 2 | 1.376 |
| vm | q6 | parallel | 4 / native-2-thread | 2 | 0.994 |
| vm | q6 | parallel | 8 / native-2-thread | 2 | 0.684 |
| vm | q6 | parallel | 16 / native-2-thread | 2 | 0.652 |
| vm | q1 | single | 1 / native-2-thread | 3 | 2.947 |
| vm | q1 | parallel | 1 / native-2-thread | 3 | 2.954 |
| vm | q1 | parallel | 2 / native-2-thread | 3 | 1.626 |
| vm | q1 | parallel | 4 / native-2-thread | 3 | 1.036 |
| vm | q1 | parallel | 8 / native-2-thread | 3 | 0.716 |
| vm | q1 | parallel | 16 / native-2-thread | 3 | 0.642 |
| vm | q12 | single | 1 / native-2-thread | 3 | 2.602 |
| vm | q12 | parallel | 1 / native-2-thread | 3 | 5.433 |
| vm | q12 | parallel | 2 / native-2-thread | 3 | 3.212 |
| vm | q12 | parallel | 4 / native-2-thread | 3 | 2.361 |
| vm | q12 | parallel | 8 / native-2-thread | 3 | 1.799 |
| vm | q12 | parallel | 16 / native-2-thread | 3 | 4.921 |
| vertical16 | q6 | single | 1 / small-memory-t2 | 2 | 1.394 |
| vertical16 | q1 | single | 1 / small-memory-t2 | 3 | 2.120 |
| vertical16 | q12 | single | 1 / small-memory-t2 | 3 | 2.081 |
| vertical16 | q6 | single | 1 / aggregate-eight-t2 | 2 | 1.364 |
| vertical16 | q6 | single | 1 / aggregate-eight-t4 | 3 | 0.817 |
| vertical16 | q6 | single | 1 / aggregate-eight-t8 | 3 | 0.624 |
| vertical16 | q6 | single | 1 / aggregate-eight-t16 | 3 | 0.537 |
| vertical16 | q1 | single | 1 / aggregate-eight-t2 | 3 | 2.055 |
| vertical16 | q1 | single | 1 / aggregate-eight-t4 | 3 | 1.134 |
| vertical16 | q1 | single | 1 / aggregate-eight-t8 | 3 | 0.670 |
| vertical16 | q1 | single | 1 / aggregate-eight-t16 | 3 | 0.551 |
| vertical16 | q12 | single | 1 / aggregate-eight-t2 | 3 | 2.158 |
| vertical16 | q12 | single | 1 / aggregate-eight-t4 | 3 | 1.119 |
| vertical16 | q12 | single | 1 / aggregate-eight-t8 | 3 | 0.813 |
| vertical16 | q12 | single | 1 / aggregate-eight-t16 | 3 | 0.660 |
| vertical32 | q6 | single | 1 / aggregate-eight-t2 | 2 | 1.264 |
| vertical32 | q6 | single | 1 / aggregate-eight-t4 | 3 | 0.719 |
| vertical32 | q6 | single | 1 / aggregate-eight-t8 | 3 | 0.554 |
| vertical32 | q6 | single | 1 / aggregate-eight-t16 | 3 | 0.481 |
| vertical32 | q6 | single | 1 / aggregate-eight-t32 | 3 | 0.422 |
| vertical32 | q1 | single | 1 / aggregate-eight-t2 | 3 | 1.735 |
| vertical32 | q1 | single | 1 / aggregate-eight-t4 | 3 | 1.064 |
| vertical32 | q1 | single | 1 / aggregate-eight-t8 | 3 | 0.641 |
| vertical32 | q1 | single | 1 / aggregate-eight-t16 | 3 | 0.525 |
| vertical32 | q1 | single | 1 / aggregate-eight-t32 | 3 | 0.454 |
| vertical32 | q12 | single | 1 / aggregate-eight-t2 | 3 | 1.913 |
| vertical32 | q12 | single | 1 / aggregate-eight-t4 | 3 | 1.168 |
| vertical32 | q12 | single | 1 / aggregate-eight-t8 | 3 | 0.727 |
| vertical32 | q12 | single | 1 / aggregate-eight-t16 | 3 | 0.611 |
| vertical32 | q12 | single | 1 / aggregate-eight-t32 | 3 | 0.569 |

## Scope

- Native Function costs combine 13 original cells and eight cells from a new billing-only deployment with the identical frozen Function package and input object bytes; each row records its cohort phase. Primary latency observations were not rerun.
- Three observations per primary cell; these means do not establish a statistically optimal configuration.
- Azure Functions: 4096 MB; AWS: 3008 MiB. CPU capacity is not claimed equal.
- Approved regenerated SF10 Parquet object bytes/layout differ from AWS; frozen answers match. Cloud storage paths/transports differ.
- Azure small VM containers preserve AWS 3008 MiB; each Azure VM has separate 32-GiB OS and 30-GiB scratch disks. Hardware and memory outside containers differ.
- Blob counts are separate diagnostic observations. First 15 VM diagnostic cells validated before a later HTTP500; only the three unfinished cells were re-observed. Three valid larger-VM diagnostic cells were retained before a later transport failure; only its missing cells were completed. The counter exhausted file descriptors; missing cells use a bounded helper-process counter. Earlier valid request observations retain their original counter. Failed campaigns and the excluded faulty instrumentation probe are preserved.
- One Function diagnostic invocation failed before SQL due to the counter ZIP read permission; the permission-only correction and failed execution are preserved and included in the billing baseline.
- Function costs come from a separate three-observation native-meter cohort. Warm-only costs are not inferred from aggregate native usage.
- Periodic arrival rows are models using always-on selected VM capacity and billing-cohort Function charges; they are not new sparse measurements and do not model arrival-dependent cold starts.
- VM query-window models prorate already provisioned capacity and omit idle uptime unless explicitly modeled. The retained 16-VM pool and shared driver must not be treated as free.
- Speedup per relative subtotal is a latency/cost tradeoff score, not a percentage saving.
- Gross saved USD list rates; no free tier, credits, discounts or taxes. Query subtotals exclude setup/control/report storage requests, retained-input/intermediate storage, network transfer, logs, authentication, coordinator and complete campaign uptime. Not a total invoice.
- Physical VM scaling stops at 16; Functions and larger-VM threads still reach 32. AWS 32-VM cells are unmeasured on Azure.

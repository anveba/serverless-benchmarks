# Complete SF10 SQL latency and cost comparison

72 observed SF10 configurations: gross backend allocation/compute plus separately measured S3 requests; not total cost/invoice

## Fastest observed configuration in each family

| Query | Setup | Mean s | Backend USD/query | S3 USD/query | Modeled subtotal USD/query |
|---|---|---:|---:|---:|---:|
| q6 | EC2 / 16 workers | 0.908 | 0.0004201 | 0.0003976 | 0.0008177 |
| q6 | LAMBDA / 8 workers | 1.372 | 0.0003020 | 0.0003084 | 0.0006104 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t16 | 0.683 | 0.0001470 | 0.0004208 | 0.0005678 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t32 | 0.733 | 0.0003135 | 0.0004208 | 0.0007343 |
| q1 | EC2 / 32 workers | 0.958 | 0.0008866 | 0.0004480 | 0.0013346 |
| q1 | LAMBDA / 8 workers | 1.436 | 0.0003266 | 0.0002800 | 0.0006066 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t8 | 0.820 | 0.0001764 | 0.0002240 | 0.0004004 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t32 | 0.714 | 0.0003056 | 0.0002240 | 0.0005296 |
| q12 | EC2 / 16 workers | 3.875 | 0.0017926 | 0.0033460 | 0.0051386 |
| q12 | LAMBDA / 8 workers | 5.034 | 0.0013971 | 0.0016076 | 0.0030047 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t16 | 1.721 | 0.0003703 | 0.0009212 | 0.0012915 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t32 | 1.214 | 0.0005195 | 0.0009212 | 0.0014407 |

## All 72 configurations

| Query | Setup | n | Mean s | Backend USD/query | S3 USD/query | Modeled subtotal USD/query |
|---|---|---:|---:|---:|---:|---:|
| q6 | EC2 / single | 3 | 3.854 | 0.0001114 | 0.0002276 | 0.0003390 |
| q6 | EC2 / 1 workers | 3 | 2.701 | 0.0000781 | 0.0002350 | 0.0003131 |
| q6 | EC2 / 2 workers | 3 | 1.771 | 0.0001024 | 0.0002464 | 0.0003488 |
| q6 | EC2 / 4 workers | 3 | 1.253 | 0.0001449 | 0.0002696 | 0.0004145 |
| q6 | EC2 / 8 workers | 3 | 1.051 | 0.0002430 | 0.0003124 | 0.0005554 |
| q6 | EC2 / 16 workers | 3 | 0.908 | 0.0004201 | 0.0003976 | 0.0008177 |
| q6 | EC2 / 32 workers | 3 | 1.004 | 0.0009288 | 0.0005512 | 0.0014800 |
| q1 | EC2 / single | 3 | 2.845 | 0.0000823 | 0.0002240 | 0.0003063 |
| q1 | EC2 / 1 workers | 3 | 2.985 | 0.0000863 | 0.0002310 | 0.0003173 |
| q1 | EC2 / 2 workers | 3 | 1.830 | 0.0001058 | 0.0002380 | 0.0003438 |
| q1 | EC2 / 4 workers | 3 | 1.276 | 0.0001476 | 0.0002520 | 0.0003996 |
| q1 | EC2 / 8 workers | 3 | 1.081 | 0.0002501 | 0.0002800 | 0.0005301 |
| q1 | EC2 / 16 workers | 3 | 1.095 | 0.0005065 | 0.0003360 | 0.0008425 |
| q1 | EC2 / 32 workers | 3 | 0.958 | 0.0008866 | 0.0004480 | 0.0013346 |
| q12 | EC2 / single | 3 | 8.661 | 0.0002504 | 0.0006780 | 0.0009284 |
| q12 | EC2 / 1 workers | 3 | 11.211 | 0.0003242 | 0.0007960 | 0.0011202 |
| q12 | EC2 / 2 workers | 3 | 7.004 | 0.0004051 | 0.0008712 | 0.0012763 |
| q12 | EC2 / 4 workers | 3 | 5.008 | 0.0005792 | 0.0009772 | 0.0015564 |
| q12 | EC2 / 8 workers | 3 | 4.034 | 0.0009332 | 0.0016088 | 0.0025420 |
| q12 | EC2 / 16 workers | 3 | 3.875 | 0.0017926 | 0.0033460 | 0.0051386 |
| q12 | EC2 / 32 workers | 3 | 5.372 | 0.0049704 | 0.0091548 | 0.0141252 |
| q6 | LAMBDA / single | 3 | 5.060 | 0.0002459 | 0.0002282 | 0.0004741 |
| q6 | LAMBDA / 1 workers | 3 | 6.365 | 0.0003079 | 0.0002346 | 0.0005425 |
| q6 | LAMBDA / 2 workers | 3 | 3.522 | 0.0002667 | 0.0002460 | 0.0005127 |
| q6 | LAMBDA / 4 workers | 3 | 1.701 | 0.0002225 | 0.0002676 | 0.0004901 |
| q6 | LAMBDA / 8 workers | 3 | 1.372 | 0.0003020 | 0.0003084 | 0.0006104 |
| q6 | LAMBDA / 16 workers | 3 | 2.612 | 0.0006043 | 0.0003868 | 0.0009911 |
| q6 | LAMBDA / 32 workers | 3 | 3.023 | 0.0012868 | 0.0005412 | 0.0018280 |
| q1 | LAMBDA / single | 3 | 5.288 | 0.0002572 | 0.0002240 | 0.0004812 |
| q1 | LAMBDA / 1 workers | 3 | 7.226 | 0.0003501 | 0.0002310 | 0.0005811 |
| q1 | LAMBDA / 2 workers | 3 | 3.763 | 0.0002871 | 0.0002380 | 0.0005251 |
| q1 | LAMBDA / 4 workers | 3 | 1.890 | 0.0002598 | 0.0002520 | 0.0005118 |
| q1 | LAMBDA / 8 workers | 3 | 1.436 | 0.0003266 | 0.0002800 | 0.0006066 |
| q1 | LAMBDA / 16 workers | 3 | 1.509 | 0.0004948 | 0.0003360 | 0.0008308 |
| q1 | LAMBDA / 32 workers | 3 | 2.933 | 0.0010648 | 0.0004480 | 0.0015128 |
| q12 | LAMBDA / single | 3 | 19.920 | 0.0009735 | 0.0006780 | 0.0016515 |
| q12 | LAMBDA / 1 workers | 3 | 24.605 | 0.0011973 | 0.0007956 | 0.0019929 |
| q12 | LAMBDA / 2 workers | 3 | 12.029 | 0.0010905 | 0.0008708 | 0.0019613 |
| q12 | LAMBDA / 4 workers | 3 | 6.868 | 0.0010562 | 0.0009772 | 0.0020334 |
| q12 | LAMBDA / 8 workers | 3 | 5.034 | 0.0013971 | 0.0016076 | 0.0030047 |
| q12 | LAMBDA / 16 workers | 3 | 5.114 | 0.0023391 | 0.0033420 | 0.0056811 |
| q12 | LAMBDA / 32 workers | 3 | 9.240 | 0.0052148 | 0.0091456 | 0.0143604 |
| q6 | Single EC2 16 vCPU / small-memory-t2 | 3 | 3.636 | 0.0007822 | 0.0002276 | 0.0010098 |
| q1 | Single EC2 16 vCPU / small-memory-t2 | 3 | 2.544 | 0.0005472 | 0.0002240 | 0.0007712 |
| q12 | Single EC2 16 vCPU / small-memory-t2 | 3 | 8.584 | 0.0018465 | 0.0006776 | 0.0025241 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t2 | 3 | 2.344 | 0.0005042 | 0.0002280 | 0.0007322 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t4 | 3 | 1.331 | 0.0002863 | 0.0002776 | 0.0005639 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t8 | 3 | 0.887 | 0.0001909 | 0.0003748 | 0.0005657 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t16 | 3 | 0.683 | 0.0001470 | 0.0004208 | 0.0005678 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t2 | 3 | 2.426 | 0.0005219 | 0.0002240 | 0.0007459 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t4 | 3 | 1.348 | 0.0002900 | 0.0002240 | 0.0005140 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t8 | 3 | 0.820 | 0.0001764 | 0.0002240 | 0.0004004 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t16 | 3 | 0.841 | 0.0001809 | 0.0002240 | 0.0004049 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t2 | 3 | 8.100 | 0.0017424 | 0.0006780 | 0.0024204 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t4 | 3 | 4.093 | 0.0008804 | 0.0007072 | 0.0015876 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t8 | 3 | 2.297 | 0.0004942 | 0.0008292 | 0.0013234 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t16 | 3 | 1.721 | 0.0003703 | 0.0009212 | 0.0012915 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t2 | 3 | 3.516 | 0.0015045 | 0.0002280 | 0.0017325 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t4 | 3 | 1.244 | 0.0005322 | 0.0002564 | 0.0007886 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t8 | 3 | 0.770 | 0.0003296 | 0.0004092 | 0.0007388 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t16 | 3 | 0.837 | 0.0003581 | 0.0004208 | 0.0007789 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t32 | 3 | 0.733 | 0.0003135 | 0.0004208 | 0.0007343 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t2 | 3 | 2.332 | 0.0009981 | 0.0002240 | 0.0012221 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t4 | 3 | 1.332 | 0.0005698 | 0.0002240 | 0.0007938 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t8 | 3 | 0.803 | 0.0003436 | 0.0002240 | 0.0005676 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t16 | 3 | 0.772 | 0.0003302 | 0.0002240 | 0.0005542 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t32 | 3 | 0.714 | 0.0003056 | 0.0002240 | 0.0005296 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t2 | 3 | 8.465 | 0.0036225 | 0.0006776 | 0.0043001 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t4 | 3 | 4.167 | 0.0017832 | 0.0007020 | 0.0024852 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t8 | 3 | 2.301 | 0.0009848 | 0.0008304 | 0.0018152 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t16 | 3 | 1.486 | 0.0006361 | 0.0008992 | 0.0015353 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t32 | 3 | 1.214 | 0.0005195 | 0.0009212 | 0.0014407 |

## Modeled arrivals once per minute

| Query | Setup | Backend + requests USD/query | Shared driver USD/query |
|---|---|---:|---:|
| q6 | EC2 / single | 0.0019625 | 0.0017349 |
| q6 | EC2 / 1 workers | 0.0019699 | 0.0017349 |
| q6 | EC2 / 2 workers | 0.0037162 | 0.0017349 |
| q6 | EC2 / 4 workers | 0.0072092 | 0.0017349 |
| q6 | EC2 / 8 workers | 0.0141915 | 0.0017349 |
| q6 | EC2 / 16 workers | 0.0281558 | 0.0017349 |
| q6 | EC2 / 32 workers | 0.0560676 | 0.0017349 |
| q1 | EC2 / single | 0.0019589 | 0.0017349 |
| q1 | EC2 / 1 workers | 0.0019659 | 0.0017349 |
| q1 | EC2 / 2 workers | 0.0037078 | 0.0017349 |
| q1 | EC2 / 4 workers | 0.0071916 | 0.0017349 |
| q1 | EC2 / 8 workers | 0.0141591 | 0.0017349 |
| q1 | EC2 / 16 workers | 0.0280942 | 0.0017349 |
| q1 | EC2 / 32 workers | 0.0559644 | 0.0017349 |
| q12 | EC2 / single | 0.0024129 | 0.0017349 |
| q12 | EC2 / 1 workers | 0.0025309 | 0.0017349 |
| q12 | EC2 / 2 workers | 0.0043410 | 0.0017349 |
| q12 | EC2 / 4 workers | 0.0079168 | 0.0017349 |
| q12 | EC2 / 8 workers | 0.0154879 | 0.0017349 |
| q12 | EC2 / 16 workers | 0.0311042 | 0.0017349 |
| q12 | EC2 / 32 workers | 0.0646712 | 0.0017349 |
| q6 | LAMBDA / single | 0.0004741 | 0.0017349 |
| q6 | LAMBDA / 1 workers | 0.0005425 | 0.0017349 |
| q6 | LAMBDA / 2 workers | 0.0005127 | 0.0017349 |
| q6 | LAMBDA / 4 workers | 0.0004901 | 0.0017349 |
| q6 | LAMBDA / 8 workers | 0.0006104 | 0.0017349 |
| q6 | LAMBDA / 16 workers | 0.0009911 | 0.0017349 |
| q6 | LAMBDA / 32 workers | 0.0018280 | 0.0017349 |
| q1 | LAMBDA / single | 0.0004812 | 0.0017349 |
| q1 | LAMBDA / 1 workers | 0.0005811 | 0.0017349 |
| q1 | LAMBDA / 2 workers | 0.0005251 | 0.0017349 |
| q1 | LAMBDA / 4 workers | 0.0005118 | 0.0017349 |
| q1 | LAMBDA / 8 workers | 0.0006066 | 0.0017349 |
| q1 | LAMBDA / 16 workers | 0.0008308 | 0.0017349 |
| q1 | LAMBDA / 32 workers | 0.0015128 | 0.0017349 |
| q12 | LAMBDA / single | 0.0016515 | 0.0017349 |
| q12 | LAMBDA / 1 workers | 0.0019929 | 0.0017349 |
| q12 | LAMBDA / 2 workers | 0.0019613 | 0.0017349 |
| q12 | LAMBDA / 4 workers | 0.0020334 | 0.0017349 |
| q12 | LAMBDA / 8 workers | 0.0030047 | 0.0017349 |
| q12 | LAMBDA / 16 workers | 0.0056811 | 0.0017349 |
| q12 | LAMBDA / 32 workers | 0.0143604 | 0.0017349 |
| q6 | Single EC2 16 vCPU / small-memory-t2 | 0.0131345 | 0.0017349 |
| q1 | Single EC2 16 vCPU / small-memory-t2 | 0.0131309 | 0.0017349 |
| q12 | Single EC2 16 vCPU / small-memory-t2 | 0.0135845 | 0.0017349 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t2 | 0.0131349 | 0.0017349 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t4 | 0.0131845 | 0.0017349 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t8 | 0.0132817 | 0.0017349 |
| q6 | Single EC2 16 vCPU / aggregate-eight-t16 | 0.0133277 | 0.0017349 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t2 | 0.0131309 | 0.0017349 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t4 | 0.0131309 | 0.0017349 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t8 | 0.0131309 | 0.0017349 |
| q1 | Single EC2 16 vCPU / aggregate-eight-t16 | 0.0131309 | 0.0017349 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t2 | 0.0135849 | 0.0017349 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t4 | 0.0136141 | 0.0017349 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t8 | 0.0137361 | 0.0017349 |
| q12 | Single EC2 16 vCPU / aggregate-eight-t16 | 0.0138281 | 0.0017349 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t2 | 0.0259029 | 0.0017349 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t4 | 0.0259313 | 0.0017349 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t8 | 0.0260841 | 0.0017349 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t16 | 0.0260957 | 0.0017349 |
| q6 | Single EC2 32 vCPU / aggregate-eight-t32 | 0.0260957 | 0.0017349 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t2 | 0.0258989 | 0.0017349 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t4 | 0.0258989 | 0.0017349 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t8 | 0.0258989 | 0.0017349 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t16 | 0.0258989 | 0.0017349 |
| q1 | Single EC2 32 vCPU / aggregate-eight-t32 | 0.0258989 | 0.0017349 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t2 | 0.0263525 | 0.0017349 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t4 | 0.0263769 | 0.0017349 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t8 | 0.0265053 | 0.0017349 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t16 | 0.0265741 | 0.0017349 |
| q12 | Single EC2 32 vCPU / aggregate-eight-t32 | 0.0265961 | 0.0017349 |

## Larger-VM orchestration windows

- 16 vCPUs: $0.774413/hour; recorded orchestration window 165.083s allocates $0.0355117 to that VM, excluding other uptime and requests.
- 32 vCPUs: $1.540493/hour; recorded orchestration window 114.710s allocates $0.0490863 to that VM, excluding other uptime and requests.

## Scope

- Each performance configuration has three observations. Fastest means lowest observed mean, not a statistically established optimum.
- Performance campaigns are separate. Input data and memory budgets are recorded; data-cache conditions and effective hardware capacity are not proved equal.
- All-observation means include recorded first service use/cold mixtures. Larger-VM steady subsets are retained separately; EC2 first use is not Lambda cold start.
- EC2 backend subtotals prorate already-running allocations during query duration; they are not per-query launch prices. All retained idle VMs also accrue usage.
- S3 charges combine separate profiled diagnostic counts with profile-off performance compute/allocation costs. They are modeled subtotals, not one measured historical bill.
- S3 counts are one diagnostic observation per distributed/larger-VM configuration; repeated Lambda single controls are averaged by observation count.
- Larger-VM whole queries perform no intermediate S3 uploads, but additional threads can change GET counts. Request counts are measured separately per profile.
- For both larger VMs the aggregate memory limits are fixed at 24064 MiB/container and 12288 MB/DuckDB. The 16-vCPU VM also has a small-memory control.
- EC2 nominal vCPUs do not establish equal physical-core performance or equal Lambda CPU capacity; Lambda CPU allocation is not assigned an invented vCPU count.
- Periodic EC2 costs assume always-on right-sized backends and supported serial arrivals. Lambda reuses observed charges; no new sparse-arrival cold-start measurements.
- Shared measurement-driver allocation is shown separately. Production coordination costs are not established by these experiments.
- Excludes S3 storage retention, network, logging, authentication, provisioning and unobserved uptime. No free tier, credits, discounts or taxes applied.

# SQL parallel benchmark and AWS evaluation handoff — 2026-11-29

## Status and entry points

The AWS distributed SQL experiment is implemented in native SeBS and validated
for TPC-H Q6, Q1 and Q12 at SF10. The completed evaluation compares single Lambda,
parallel Lambda, distributed EC2 and a larger EC2 VM using multiple DuckDB threads.
The final cost report covers **72 configurations, three observations per
configuration**, with separately collected S3 request diagnostics. This is a
fixed-plan, Starling-inspired benchmark; it does not reproduce the Starling engine
or establish its published performance claims.

**Cleanup verified 2026-11-29 21:02:32 UTC:** all 134 recorded checks passed.
The 35 owned EC2 instances, six stacks, both evaluation buckets, both Lambda
functions and their owned support resources were removed. Local results and
614 cloud report files (36,082,192 bytes) are retained. The shared SeBS role and
default VPC/network were deliberately retained. No experiment needs to remain
running. This is verification of the recorded study resources, not an account-wide
audit or a statement about historical charges.

- [Reproduction and implementation guide](../docs/sql-parallel-aws.md)
- [All 72 aggregate latency/cost rows](results/sql-parallel-aws-costs.md)
- [Aggregate JSON, settings and cleanup proof hashes](results/sql-parallel-aws-summary.json)
- [Earlier DuckDB overhead investigation](../docs/sql-aws-duckdb-overhead.md)
- The separate `720.sql-postgresql` benchmark is documented in the PostgreSQL
  handoffs. This experiment uses DuckDB over Parquet, without a PostgreSQL server.

## Native SeBS execution

`sebs experiment invoke sql-parallel` uses `SqlParallel`, the existing
`710.sql-query` package, native `AWS.LibraryTrigger`, `ExecutionResult`, `Result`
and benchmark validation. A single Lambda deployment accepts independent stage
invocations; more workers means a larger invocation concurrency cap, not a
promise of that many distinct Lambda environments.

| Variant | Work performed |
|---|---|
| `single` | The unchanged complete query in one invocation |
| `parallel`, one worker | Distributed stages and final merge, with one invocation at a time |
| `parallel`, multiple workers | The same distributed plan with more concurrent tasks |
| Q6 | Split lineitem files, filter and sum partial revenue, merge sums |
| Q1 | Split lineitem files, compute group sums/counts, merge with weighted averages |
| Q12 | Partition lineitem and orders by join key, join matching partitions, merge counts |

Files are assigned round-robin, once per producing stage. Actual scan task counts
are bounded by the available file count. Q12's two table-partition stages have
separate barriers; there is no inter-stage pipelining or speculative execution.
Intermediate Parquet is written to S3 and keys are passed between invocations.
The final stage returns rows. Neither Q3 nor Q21 has a distributed plan here.

DuckDB generates TPC-H inputs and reference answers during preparation, outside
timed cloud queries. The measured execution uses frozen Parquet inputs and
validated answers. SF10 is a TPC-H scale designation, not exactly 10 GiB of
compressed Parquet: this study used 46 objects totaling 2,918,904,800 compressed
bytes. Input values/package identities were checked; cache equivalence is not
established by those checks.

The complete-query timer starts before the first task dispatch and ends when
final rows arrive. Invocation/transport, S3 reads and writes, barriers, merge,
serialization and in-query coordinator work are included. Answer validation and
full between-query snapshots are outside it. Each task records native Lambda
billing and a response. Failures drain submitted tasks and stop subsequent work;
queries are not automatically retried. Fresh output directories are required.

Incremental recording v2 appends `task-journal.jsonl` under the result lock and
writes full snapshots between queries. Earlier full-history checkpoint campaigns
showed growing recording/lock overhead; do not pool them with the final v2 study.
A closed journal line is recoverable evidence, not a power-loss/fsync guarantee.

## Integration boundary and code map

The ordinary deployment path builds/uploads/deploys through SeBS. Optional
`--attachment` binds the same native experiment to a frozen existing AWS function
and input manifest, checking ownership, package/allocation, quota and object
identities. `--attachment-check-only` performs no benchmark SQL. Final Lambda
measurements ran native SeBS on an AWS driver rather than from WSL, to reduce
transport-location differences in comparisons.

| Area | Main files |
|---|---|
| Native experiment, scheduler, journal | `sebs/experiments/sql_parallel.py` |
| Frozen attachment | `sebs/experiments/sql_attachment.py`, `sebs/cli.py` |
| Registration | `sebs/experiments/__init__.py` |
| SQL/stage execution | `benchmarks/700.analytics/710.sql-query/python/function.py`, `queries.py` |
| Summary/efficiency | `scripts/sql_parallel.py`, `scripts/sql_parallel_summary.py` |
| Examples | `configs/sql-parallel-aws*.json` |
| Cloud native coordinator | `evaluation/sql/parallel_sebs_driver.py`, `parallel_sebs_worker.py` |
| Single/distributed EC2 baselines | `evaluation/sql/parallel_ec2*.py`, including cluster/scale helpers |
| Larger-VM baselines | `evaluation/sql/parallel_ec2_vertical*.py` |
| Price/request evidence and reports | `evaluation/sql/parallel_*cost*.py`, `parallel_s3_*.py` |
| Final report | `evaluation/sql/parallel_complete_cost_report.py` |
| Owned cleanup | `evaluation/sql/parallel_cleanup.py`, `parallel_cleanup_finish.py` |

Native Lambda benchmarking does not depend on the optional EC2 provisioning and
comparison helpers. EC2 services call the same native package/stage code through
private authenticated HTTP; they are evaluation adapters, not another native SeBS
cloud deployment target. No arbitrary SQL API or general query optimizer was
added. AWS is the validated distributed execution path; Azure/GCP parallel
integration and a new managed-query-service comparison are not completed here.

## Allocation and completed matrix

DuckDB 2.0.0, x86-64, SF10 S3/httpfs inputs; baseline execution has profiling off.
Lambda uses Python 3.12, 3008 MiB, two DuckDB threads and 1536 MB DuckDB memory.
Small query VMs use `m7i-flex.large`, two vCPUs/8 GiB host memory, with query
containers capped at 3008 MiB and DuckDB at 1536 MB. CPU capacity is not proven
equal to Lambda. The AWS driver is a separate small VM and is priced separately.

| Family | Configurations per query | Total cells |
|---|---|---:|
| Lambda | Single plus distributed 1/2/4/8/16/32 workers | 21 |
| EC2 cluster | Single plus distributed 1/2/4/8/16/32 physical query VMs | 21 |
| One 16-vCPU VM | Small-memory two-thread control; aggregate-memory 2/4/8/16 threads | 15 |
| One 32-vCPU VM | Aggregate-memory 2/4/8/16/32 threads | 15 |

The 16-vCPU VM is `m7i-flex.4xlarge` (64 GiB host memory); the 32-vCPU VM is
`m7i-flex.8xlarge` (128 GiB). Aggregate-memory containers are capped at 24064 MiB,
with 12288 MB DuckDB memory, on both larger VMs. The small-memory control has
3008 MiB/container and 1536 MB/DuckDB. CPU quotas remain 16 or 32 respectively;
thread count controls DuckDB parallelism. Aggregate memory matches eight small
worker containers, not sixteen/thirty-two workers' total memory.

Every cell has three validated complete-query performance observations. Counts
are 216 selected observations across the 72 cells; earlier controls, failed trials,
readiness and diagnostics are additional and not silently included. All 32 EC2
workers were physical VMs. Oversubscribing eight VMs with 16/32 tasks was discussed
but is not the final physical-worker comparison.

## Main observations

In the final Lambda cohort, eight workers had the lowest observed mean for all
three queries. Relative to single Lambda:

| Query | Single s | Eight workers s | Speedup | Modeled Lambda + S3 USD/query |
|---|---:|---:|---:|---:|
| Q6 | 5.060 | 1.372 | 3.69× | 0.0006104 |
| Q1 | 5.288 | 1.436 | 3.68× | 0.0006066 |
| Q12 | 19.920 | 5.034 | 3.96× | 0.0030047 |

Four Lambda workers offer a useful latency/cost tradeoff, especially Q6. More
workers do not guarantee lower latency: small tasks, invocation/coordination,
barriers and intermediate requests become material. Q12's shuffle request count
and cost grow sharply. Operator/request evidence supports these tradeoffs; it
does not assign every millisecond to one mechanism.

Fastest observed mean in each family (three samples/cell, not a proven optimum):

| Query | Distributed EC2 | Parallel Lambda | One 16-vCPU VM | One 32-vCPU VM |
|---|---:|---:|---:|---:|
| Q6 | 0.908s (16 workers) | 1.372s (8) | 0.683s (16 threads) | 0.733s (32 threads) |
| Q1 | 0.958s (32 workers) | 1.436s (8) | 0.820s (8 threads) | 0.714s (32 threads) |
| Q12 | 3.875s (16 workers) | 5.034s (8) | 1.721s (16 threads) | 1.214s (32 threads) |

The larger VM avoids the distributed intermediate shuffle and performs well for
these sizes. This does not establish the same ordering at much larger scales.
Separate campaigns, three samples and uncontrolled cache/hardware variation limit
statistical conclusions. All-observation means include recorded initial/cold
samples; warm-only Lambda and EC2 steady subsets are separate, different filters.

## Cost calculation and interpretation

Saved AWS Price List evidence supplies first-tier gross USD rates, units, SKU and
effective date. No free tier, credits, discounts or taxes are applied.

- Lambda compute = sum of native billed GB-seconds × USD/GB-second. Every
  partial, partition, join and merge invocation is included. Invocation charges
  add recorded executions × USD/request.
- EC2 busy allocation = configured VM count × hourly compute/disk/public-IPv4
  allocation × complete-query seconds / 3600. This prorates already running VMs;
  it is not a per-query VM launch price. Actual retained-fleet idle allocation is
  recorded separately where evidence supports it.
- S3 requests = (GET + HEAD) × saved read-request rate + PUT × write-request rate.
  Counts come from separate profiled diagnostics, not inferred bytes. Completed
  uploads/request counters are reconciled; each configuration has diagnostic
  evidence, generally one observation. These counts are combined with profile-off
  performance billing/allocation, so the combined result is a modeled subtotal.
- Compute efficiency = speedup / relative billed GB-seconds. The dollar version
  divides speedup by relative selected cost subtotal. Neither is a percentage
  saving. Check the column's scope before comparing an older compute-only report.

The final full table has no missing S3 diagnostic subtotal among its 72 cells.
Earlier reports with unknown request counts are historical checkpoints. For
example, final Lambda Q6/single S3 USD is 0.0002282 after averaging repeated
single diagnostics; earlier single-diagnostic reports differ slightly.

At sparse modeled arrivals, always-on EC2 pays for the interval, while Lambda
reuses measured invocation charges. Intervals 10/60/300 seconds are models, not
new sparse experiments or measured cold-start probabilities. The shared driver
is separately allocated to both paths. Input/intermediate storage retention,
network, logging, authentication, provisioning and unobserved uptime remain
excluded. Do not call these subtotals total system cost or an invoice.

Saved rates include Lambda compute 0.0000166667 USD/GB-second, requests 0.0000002
USD/execution, S3 reads 0.0000004 USD/request and writes 0.000005 USD/request.
Small VM allocation is 0.104093 USD/hour; the 16-/32-vCPU VM allocations are
0.774413/1.540493 USD/hour, each including its recorded 30-GiB gp3 and public IPv4.

## Earlier DuckDB overhead investigation

This separate SF1 investigation explained where much of the original VM/Lambda
gap occurred. It is context, not pooled SF10 parallel evidence. A shared pinned
execution core, local versus S3 data, profiling off/on, 2048/3008-MiB Lambda,
one/two threads, operator profiles, minimal responses, native arithmetic/memory
probes and materialized-table controls were exercised.

The evidence locates substantial differences inside SQL execution, in addition
to opening/setup and an outer client residual. Larger Lambda allocation improved
two-thread scaling. Differences persisted with one thread, local files and
materialized inputs. Captured plans matched across backends for the compared
queries. Minimal warm responses showed roughly 19–22 ms Lambda client residual
versus about 2 ms EC2; this includes platform/wrapper/transport, not isolated
network latency.

Native division and expression controls showed operation-sensitive differences;
division was not established as the explanation for every TPC-H query. Guest CPU
identifiers differed, but virtualization can mask physical hardware. Hardware
performance counters were denied in both environments. Exact physical host CPU,
clock, sharing and instruction-level attribution remain unresolved. Do not claim
identical CPUs, an exact Lambda vCPU quota, or certainty that sharing caused the gap.

## Evidence locations and continuation

Local raw evidence remains under these ignored paths:

- `results/sql-aws-overhead/runs/`: SF1 diagnostic cohorts.
- `results/sql-parallel-aws-ec2/native-sebs/runs/sf10-incremental-01/collected/sql-parallel/`:
  final native Lambda performance, tasks, journal and billing.
- `results/sql-parallel-aws-ec2-cluster/runs/scaling-01/`: 1/2/4/8 EC2 study.
- `results/sql-parallel-aws-ec2-scale/runs/scaling-32-01/`: physical 16/32 extension
  and fresh controls. The combined report selects campaigns explicitly.
- `results/sql-parallel-aws-ec2-vertical-paid/runs/vertical-01/` and
  `results/sql-parallel-aws-ec2-vertical-32/runs/vertical-32-01/`: larger-VM studies.
- `results/sql-parallel-aws-ec2-vertical-s3/vertical-s3-01/`: 30 larger-VM diagnostics.
- `results/sql-parallel-aws-costs/complete-sf10/`: authoritative full JSON/MD/CSV,
  including nested provenance with 79 verified local source hashes.
- `results/sql-parallel-aws-cleanup/`: final verification, captured ownership,
  billing archives and `cloud-reports/`. Keep this locally; do not publish resource
  identities, credentials or deployment cache.

Retain failed trials: initial Lambda concurrency-ten rejection at sixteen workers,
earlier full-history checkpoint studies, installation/attachment failures,
ambiguous receipt reads and the rejected Free-plan larger-VM launch. Later quota
approval and Paid-plan activation enabled completed physical-scale studies; those
failures are not performance samples. Receipt recovery must read the original
record rather than re-execute SQL.

Offline checks rerun during this handoff: **27 tests passed** covering the native
parallel experiment, frozen attachment, complete-cost pricing and owned cleanup.
All 79 source hashes and final cleanup success were also rechecked locally.
No new SQL, AWS requests, resource changes or Git commands were run for this handoff.
These targeted checks do not replace every historical test or rerun cloud results.

The current evaluation is complete for its recorded scope. Optional future work
includes more independent repetitions, new input scales, controlled sparse/cold
arrivals, further coordinator/shuffle optimization, managed-engine baselines,
Azure/GCP support and invoice reconciliation. Reproduction requires fresh
resources and state; do not reuse deleted deployment plans as live resources.
The tracked suite currently stops at sixteen workers: explicitly configure
`workers: [1, 2, 4, 8, 16, 32]` for the completed scaling matrix and verify the
actual regional concurrency quota before launching. No cloud setup is needed
to review or commit this work.

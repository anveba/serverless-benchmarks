# Azure distributed SQL evaluation handoff — 2026-12-04

## Status

**Completed:** 69 primary configurations, 207/207 validated observations, all 69
Blob request diagnostics, and all 21 native Function cost cells. The cost cells
use 63 observations and 918 reconciled native executions across two preserved
cohorts: 13 original cells and eight billing-only recovery cells. The primary
performance campaign was not rerun.

**Cleanup verified for both owned groups:** no checked study resources remain.
Complete JSON, CSV, Markdown comparisons, standalone latency/cost figures and
compact reconciliation/cleanup proofs are under `handoff/results/azure-sql-parallel/`.

The study repeats the AWS fixed-plan, Starling-inspired Q6/Q1/Q12 experiment;
it does not implement the Starling engine or a general distributed query engine.
This is DuckDB over Parquet, separate from the PostgreSQL benchmark.

## Comparison matrix

| System | Configurations per query | Observations |
|---|---|---:|
| Functions | Whole query; distributed 1/2/4/8/16/32 invocation cap | 63 |
| Physical VMs | Whole query; distributed 1/2/4/8/16 VMs | 54 |
| One 16-vCPU VM | 2-thread small-memory control; aggregate-memory 2/4/8/16 threads | 45 |
| One 32-vCPU VM | Aggregate-memory 2/4/8/16/32 threads | 45 |

Three primary observations per configuration. Profiled diagnostics are separate.
Cold/first-use and warm/steady subsets are retained; these classifications do not
prove equal data-cache state. No automatic SQL retries or hidden query warmups.

## Differences from the saved AWS campaign

- Azure Functions use 4096 MB; AWS used 3008 MiB. Function CPU equivalence is not
  claimed. Both use two DuckDB threads and a 1536-MB DuckDB memory limit.
- Physical VM scaling stops at 16 because the subscription permits 20 regional
  public IPv4 addresses. Sixteen workers, the driver and two larger VMs use 19.
  The three AWS 32-VM cells are **not measured on Azure**, not failed or zero.
- The approved regenerated SF10 manifest has 46 Parquet files totaling
  **2,918,901,581 bytes**. The three frozen query answers match. Forty-four object
  byte representations differ from the saved AWS campaign; byte-identical input
  or universal data/cache equivalence must not be claimed.
- SQL core files and DuckDB 2.0.0 native library match the AWS package. Invocation
  transports, cloud storage extensions and platform wrappers differ.
- Azure worker VMs are Standard_D2s_v5, with 3008-MiB containers, two vCPUs and a
  1536-MB DuckDB limit. Larger profiles preserve AWS's 24064-MiB container and
  12288-MB DuckDB limits, plus the 16-vCPU small-memory control.
- Azure uses a 32-GiB OS disk and separate 30-GiB Premium SSD v2 scratch disk at
  provisioned 3000 IOPS/125 MB/s. Effective VM storage limits and hardware differ
  from AWS; provisioned disk settings do not establish equal throughput.

## Native SeBS boundary

Function queries run through `sebs experiment invoke sql-parallel`, `SqlParallel`,
`Azure.HTTPTrigger`, native result recording and frozen-answer validation. The
cloud driver calls the same experiment; it is not an independent Function SQL
coordinator. Frozen attachment checks verify the owned application, hosting,
publication artifact, package hash and immutable input object identities.

The optional Azure attachment is implemented. Ordinary non-attached Azure
parallel deployment/data preparation remains outside this helper; `prepare()` is
still the AWS path. VM services are evaluation adapters around the same frozen
package and shared stage plans, not another SeBS deployment provider.

Q6 and Q1 use file partials plus a final merge. Q12 partitions both tables,
joins corresponding partitions, then merges. Intermediate Parquet lives in Blob.
A distributed one-worker run retains its extra stages and invocation overhead.
Complete-query timing includes dispatch, transport, reads/writes, barriers and
merge; validation and full between-query snapshots are outside it.

## Cost evidence and interpretation

Primary latency runs have counters/profiling off. Separate diagnostics count
actual Blob GET, HEAD, PUT/block/commit and list operations, including shuffle.
Completed uploads reconcile to the native output keys. Failed or unknown request
observations are not silently priced as zero.

Azure native billing metrics publish after execution and cannot safely be split
at the query's immediate wall-clock boundary. The billing cohort runs one
configuration at a time, reconciles all expected executions, then waits for
stable cumulative native usage before the next configuration. MB-milliseconds
are divided by 1,024,000 to obtain GB-seconds. Gross costs use saved regional USD
list rates. The cohort's cold/warm distribution and latencies remain separate
from the rotated primary campaign; warm-only costs are not inferred from aggregate
native usage.

VM query costs prorate compute, OS/scratch disks and IPv4 to a busy window. The
selected worker capacity, retained pool and shared driver are distinct. Periodic
arrival costs are models, not new sparse-arrival measurements. Query subtotals
exclude setup/control/report requests, storage retention, network, logs and full
campaign uptime unless separately stated. Credits/free tiers/taxes are not
subtracted. These are evidenced allocation models, not an invoice.

Speedup / relative modeled subtotal is a latency-cost tradeoff score, not a
percentage saving. Lowest observed mean from three samples is not a proven
statistical optimum.

## Preserved preparation and diagnostic issues

- The original ZIP lacked an explicit `six` dependency; a repaired common
  primary package was verified before the 207 observations.
- The expired first cleanup service was found stopped before its deadline. Azure
  fallback schedules deallocated all original VMs. Before resuming, the driver
  identity, active watchdog, lease and independent shutdown were restored;
  scratch mounts were made persistent across reboots.
- Separate request diagnostics exhausted file descriptors. The optional counter
  now uses a separate, bounded helper process with streamed bodies and pooled
  upstream TLS. Only unfinished diagnostic cells were completed with it; valid
  earlier observations are retained with their original provenance.
- One diagnostic logging prototype was faulty and is excluded. A Function
  diagnostic failed before SQL because the optional counter's ZIP entry was
  mode 0600; the permission-only revision sets 0644 and preserves every file's
  contents. Its one failed native execution is included in the billing baseline.
- The original primary package is preserved. Later Function revisions change
  only the optional diagnostic counter and then its read permission; all other
  package bytes, including SQL and DuckDB, are unchanged.

## Billing interruption and completed recovery

The billing cohort completed 13 isolated cells, then stopped while collecting
Q1/32-worker metrics: Azure Monitor returned `errorCode=Throttled` for
`AlwaysReadyFunctionExecutionCount`. This was not a SQL failure. All three
Q1/32 answers validated (99 task invocations); demand usage reached the expected
1,645 cumulative executions, but only two demand-meter snapshots were preserved
at that total, with the second missing the throttled metric. The required three
complete stable snapshots were not obtained. No Q12 billing cells were submitted.

A post-deletion historical metrics request returned unavailable. Do not infer
Q1/32 cost from incomplete closure evidence or estimate Q12 native usage from
handler duration. The read-only polling code now retries explicit metric
throttling, resets the stability count, and never resubmits SQL. Other monitoring
errors still fail closed. The original failed campaign remains unchanged.

The user authorized a billing-only recovery. A new owned group
`sebs-parallel-5520d0a18669` hosted one driver and one Function app, with the same
frozen package and input object bytes. Its eight cells (Q1 parallel32 and all
seven Q12 variants) completed three validated observations each. Native meters
reconciled all 597 executions. Explicit monitoring throttles were retried as
read-only polls, with no SQL retries. Each cost cell has three preserved stable
snapshots; the collector used 60-second polling in recovery.

The 13 original cost cells and eight recovery cells form a disjoint 21-cell
matrix. Each cost row records its cohort phase; cold/warm distributions and
billing-cohort timings remain separate from the primary latency campaign.
Original failed/incomplete observations remain preserved, including the earlier
valid but unclosed Q1/32 billing attempts. They are not declared uncharged.
The recovery group was deleted only after collecting raw evidence and generating
the complete report. Combined cleanup verification confirms both groups absent
and no resources carrying either unique study ownership tag.

## Local evidence

All raw evidence is under Git-ignored `results/sql-parallel-azure/`:

- `reports/primary-latencies.json`: all 69 primary cells and source hashes.
- `reports/complete-cost-report.{json,csv,md}`: all 69 configurations, fully evidenced cost subtotals.
- `reports/aws-comparison.{csv,md}`: all 69 matched AWS/Azure configurations; three Azure 32-VM cells remain explicitly unmeasured.
- `reports/billing-reconciliation.json`: 21 native cost cells, 63 billing observations and 918 priced native executions.
- `combined-cleanup-verification.json`: original and recovery groups verified removed.
- `billing-interruption-analysis.json`, `billing-recovery-plan.json`: preserved interruption evidence and original recovery scope. Recovery execution is recorded separately in `results/sql-parallel-azure-billing-recovery/`.
- `cleanup-verification.json`: group absent and no remaining uniquely tagged resources.
- `jobs/functions-scaling-32-01/collected/`: native Function primary observations.
- `jobs/vm-scaling-16-01/collected/`: final physical VM matrix.
- `jobs/vertical16-*/collected/`, `jobs/vertical32-*/collected/`: larger-VM runs.
- `jobs/functions-costs-32-01/collected/`: native cumulative-meter cohort.
- `revisions/`: original plans, ZIP/publication changes and diagnostic provenance.
- `planning-prices/`: saved USD/CHF price records; rounded zero CHF Function
  prices are unknown, not free.
- `pre-billing-vm-power-states.json`: all 18 query VMs verified deallocated.

Do not commit private login/runtime bundles, caches, generated datasets or raw
results. Compact aggregates and cleanup proof are copied under
`handoff/results/azure-sql-parallel/`; the final cost and cleanup status is explicit. No Git commands have been run by the agent.

## Offline reporting and checks

The complete report is reproducible without cloud access:

```bash
python-venv/bin/python -m evaluation.sql.parallel_azure_report --state-dir results/sql-parallel-azure --output-dir results/sql-parallel-azure/reports
```

The 13-cell partial extraction remains available from original raw evidence;
do not overwrite the final combined cost pointer with that historical subset.
Native recovery evidence is under `results/sql-parallel-azure-billing-recovery/`.
The latest relevant offline suite passed 44 tests. Final evidence checks verify
all 69 configurations/207 primary observations, every priced native closure
snapshot hash, 21 unique cost cells/918 native executions, matched AWS coverage,
positive finite cost/latency fields and successful cleanup for both groups.
No Git commands were run by the agent.

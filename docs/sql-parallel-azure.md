# Azure distributed SQL evaluation

The Azure study repeats the AWS Q6/Q1/Q12 SF10 evaluation using the native SeBS
`SqlParallel` experiment and Azure `HTTPTrigger`. Query splitting, shuffle, joins,
merge logic and answer validation use the existing benchmark implementation.

## Frozen comparison

- Whole Function plus distributed 1/2/4/8/16/32 Function workers.
- Whole VM plus distributed 1/2/4/8/16 physical query-worker VMs.
- One 16-vCPU VM: small-memory two-thread control, then aggregate-memory
  2/4/8/16-thread profiles.
- One 32-vCPU VM: aggregate-memory 2/4/8/16/32-thread profiles.
- Three observations per performance cell, 69 final configurations (207 primary observations).
- No automatic query retries or hidden warmup. Cold/first-use classification is
  recorded separately; it does not establish identical data-cache conditions.

Azure Functions use 4096 MB; the saved AWS Functions used 3008 MiB. Both use two
DuckDB threads and a 1536-MB DuckDB limit. These are not equal CPU allocations.
The original SQL core files and DuckDB 2.0.0 native binary match across packages;
platform wrappers, storage extension and invocation transport differ.

The approved regenerated SF10 dataset has 46 Parquet objects and validated frozen
Q6/Q1/Q12 answers. Its Parquet object bytes differ from the original AWS dataset.
All Azure paths must use this one immutable regenerated manifest; a comparison
must disclose the historical AWS input difference.

Each small VM container has 3008 MiB and two vCPUs. Aggregate-memory vertical
profiles use 24064 MiB and a 12288-MB DuckDB limit. Azure query scratch uses a
separate 30-GiB Premium SSD v2 disk at 3000 IOPS/125 MB/s, with an additional
32-GiB OS disk. This differs from the original AWS single attached OS disk.

Azure physical VM scaling stops at 16 because Sweden Central allows 20 public
IPv4 addresses for this subscription. Sixteen workers, one driver and the two
larger VMs use 19. Functions still scale to 32, and the 32-vCPU single VM still
uses up to 32 DuckDB threads. The three AWS 32-VM cells have no Azure result;
reports must mark them as unmeasured, not zero or failed.

## Setup and ownership

`evaluation.sql.parallel_azure_control` handles receipt-backed storage, network,
Function-hosting setup and frozen uploads. Azure credentials remain in a private
0600 local file and are never included in source bundles, ARM customData, result
snapshots or cloud VM environments. Private VM artifacts use managed identities.

Function deployment is initially closed to inbound query traffic. The intended
measured caller is the cloud driver, matching the AWS coordinator location.
The `--attachment` path checks live hosting, publication, package bytes and input
objects before using the native experiment. Ordinary non-attached Azure parallel
deployment is not implemented by this evaluation helper.

ARM submission receipts are written before deployment. An ambiguous or failed
submission requires inspection; setup does not silently repeat it. Corrected
known failures use a new deployment revision with the same owned resource names.

## Spending controls

The user ceiling is USD 100, with confirmed CHF 105.51 credits expiring December
9, 2026. The ordinary spending target is USD 20. Positive saved list rates are
used for reservations; credits are not assumed to reduce gross list costs.

Before compute launch, a short renewable driver lease and an independent maximum
runtime must be deployed. The watchdog verifies the exact group ID and owner tag
before requesting deletion. VM shutdown schedules provide a second compute
fallback. Shutdown alone leaves disks; full group removal and verification are
required. Neither an Azure budget alert nor an asynchronous deletion request is
a hard invoice cutoff. The safety module's `watchdog_deployed: false` means that
preparing a policy has not yet installed any cloud safeguard.

## Cost evidence

Primary latency runs keep profiling/request counters off. Separate diagnostic
runs count actual Blob operations, including intermediate writes. Those timings
are not pooled with baseline performance. Unknown operations or failed requests
are retained and investigated rather than silently priced as zero.

Flex native execution meters aggregate time windows. All 21 Function cost cells
were reconciled using two isolated billing cohorts: 13 original cells and eight
billing-only recovery cells. Each cell has three validated observations and
three stable native-meter snapshots. These cohorts remain separate from the
main rotated performance matrix. Handler RSS or SQL duration alone is not a
native Flex billing measurement.

The complete study contains 207 validated primary observations and 69 Blob
request diagnostics. Both owned resource groups are verified removed. See the
[handoff](../handoff/AZURE_SQL_PARALLEL_HANDOFF.md) and
[results summary](../handoff/results/azure-sql-parallel/study-summary.md).

Reports must include Function compute/invocations, Blob operations, provisioned
VM/disk/IP allocation and the separate shared driver. Any omitted retention,
network or logging charges must remain explicit. Gross list costs are not an
invoice and do not subtract free tiers, credits, discounts or taxes.

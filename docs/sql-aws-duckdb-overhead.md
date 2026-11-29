# AWS DuckDB overhead investigation

Final status (2026-11-29): the recorded diagnostic studies and subsequent SF10
parallel evaluation are complete. All owned cloud resources were removed and
verified; the commands below describe the historical workflow. See the
[current handoff](../handoff/SQL_PARALLEL_HANDOFF.md) for conclusions, remaining
hardware uncertainty, preserved evidence and cleanup status. Do not treat old
deployment state as a live environment.

This is a new diagnostic cohort, not a rerun using the original deleted cloud
resources and Parquet bytes. No Git commands or cloud actions are performed by
the assistant. The user runs each cloud step and checks the output before continuing.

## Evidence from the original moderate workload

Saved 3x100 request results/backend under results/sql-ec2/workloads-100/moderate
show the following warm Lambda minus EC2 differences (mean milliseconds/query):

| Query | Client latency difference | SQL-stage difference |
|---|---:|---:|
| Q6 | 196.8 | 115.1 |
| Q1 | 418.3 | 312.4 |
| Q12 | 256.1 | 155.3 |
| Q3 | 235.1 | 121.6 |
| Q21 | 358.5 | 236.7 |

Driver queueing averaged about 0.3 ms. Two cold Q6 calls are excluded from warm
Lambda means. Other query groups have 60 observations/backend; warm Lambda Q6
has 58. These are descriptive comparisons of a historical cohort.

The SQL-stage difference accounts for roughly 52–75% of each warm latency gap.
It includes remote reads and differing instrumentation, so this is not evidence
that CPU alone or network alone caused the gap. Original Lambda collected DuckDB
JSON profiling and HTTP logs while the VM used simpler instrumentation. CPU
allocations also differed despite both using two DuckDB threads. Remaining client
time includes wrapper work/serialization/transport; do not label it network time.

## Diagnostic design

Use one identical execution core on EC2 and Lambda, with pinned DuckDB 2.0.0,
2 threads, 1536MB per-connection budget, fresh connections and external file
cache disabled. Keep Lambda allocation at 2048MB for the initial comparison.
This matches nominal settings, not physical CPU resources.

The prepared core is evaluation/sql/duckdb_overhead_runner.py. It supports fixed
query IDs only, a noop probe, S3 vs preloaded local Parquet and a profiling toggle.
Use the same source bytes on both backends. It times import/open, extension load,
credential acquisition, view setup, profiling setup, SQL/fetch, profiling collection,
result conversion/JSON generation, connection close and complete core execution.
These are diagnostic boundaries; the outer wrappers still need client/handler and
actual response-serialization timestamps. Local file transfer/preloading must be
separate and excluded from local SQL timings, with hashes checked on both hosts.

Workloads will be serial (max-in-flight 1), with cold/warm markers preserved and
alternating/interleaved variants to reduce time/cache drift. Start with remote
profiling off/on, then local files and noop. CPU/resource measurements and a Lambda
memory treatment follow if the initial stage breakdown supports them. No claim
of a pinpointed cause is made before the controlled data is collected.

## Current progress and next command

AWS credentials and Docker Desktop WSL integration were verified by the user.
The original SQL VM, driver and Lambda are absent; original S3 bucket returned
404. SF1 was regenerated locally using DuckDB 2.0.0: 20 Parquet files, 274.73 MB.
SHA-256/size/local-path records are in results/sql-aws-overhead/local-data.json.
Keep data, manifests and new deployment state local; do not commit credentials.

Run a read-only preflight (about 20–60 seconds):

```bash
python -m evaluation.sql.duckdb_overhead preflight \
  --state-dir results/sql-aws-overhead \
  --region us-east-1
```

This verifies all input hashes and Docker readiness, selects a default-VPC public
subnet with an Internet Gateway route and matching VM offering, freezes an Ubuntu
24.04 x64 AMI candidate, and records quota/headroom and source hashes in a
timestamped preflights file. It creates no resources and runs no benchmark queries.
The conservative active-vCPU estimate counts all instance families and is not
authoritative quota usage; neither quota nor offerings reserve capacity.

Deployment/replay/collection and cleanup are the next implementation steps after
successful user preflight; they are not implemented by this initial helper.
Do not launch using the old deleted-resource state under results/sql-ec2.

Offline checks:

```bash
python -B -m unittest tests.test_duckdb_overhead -q
```

The tests execute a tiny local Q6 fixture with profiling both ways, check actual
answers and phase accounting, reject unsupported query/mode/profile input, verify
noop needs no data/credentials and detect changed input hashes before any AWS call.


## Local artifact build after successful preflight

The user preflight verified 20 input hashes, Docker 28.4.0, zero active estimated
vCPUs and adequate quota for two m7i-flex.large VMs in us-east-1a. No resources
were created. The frozen candidate image is retained in the timestamped preflight.

Build the diagnostic package locally (typically 3–8 minutes, longer for an initial
large image download):

```bash
python -m evaluation.sql.duckdb_overhead_build \
  --state-dir results/sql-aws-overhead
```

This pulls the official AWS Lambda Python 3.12 Linux/amd64 base image, records its
immutable image ID/digests, installs DuckDB 2.0.0 and boto3 1.43.123, and bundles the
httpfs extension using the HTTPS DuckDB repository. The same runner, entry handler,
SQL strings and pinned native wheel are packaged for use on both EC2 and Lambda.
The build records the full resolved Python dependency versions and source hashes.
This controls application/package differences; EC2's OS/Python runtime and Lambda's
platform still require live metadata checks and are not claimed identical hardware.

The build container receives no host AWS credential variables. Before zipping,
it tests noop and a tiny synthetic local Q6 with profiling off/on. This is an
offline packaging check, not an SF1 benchmark observation. The actual local SF1
files are not embedded; the generated manifest records their hashes and planned
S3 keys/local-cache locations. No S3 bucket, IAM role, Lambda or EC2 instance is
created by this command. The deployment plan names are reserved locally only.

Output is results/sql-aws-overhead/build/diagnostic.zip, runtime.json,
base-image.json and build-status.json. A completed artifact has a SHA-256 record
and uncompressed ZIP size check. Preserve a failed build and inspect its status
before trying again; the helper refuses to overwrite an existing build directory.
Cloud deployment and cleanup scripting follow after the user's build succeeds.

Additional offline tests:

```bash
python -B -m unittest tests.test_duckdb_overhead tests.test_duckdb_overhead_build -q
```

The host tests cover real local query answers/phase accounting and mocked artifact
assembly, input validation, environment markers, frozen manifests and absence of
credential forwarding. The real container build/smoke test is performed by the
user command above, not asserted complete by the assistant's mocked build test.


## Owned AWS deployment

The user's artifact build passed in the actual container: Python 3.12.16,
DuckDB 2.0.0, compressed ZIP 49.91 MB. Its exact hash is in build-status.json;
no AWS resources were created during that build. The base image digest and full
resolved dependency versions are preserved.

Submit a fresh deployment (about 2–5 minutes for the command, then typically
8–15 minutes for CloudFormation and VM bootstrap):

```bash
python -m evaluation.sql.duckdb_overhead_aws deploy \
  --state-dir results/sql-aws-overhead
```

This creates a named, ownership-tagged CloudFormation bucket foundation, uploads
the hash-checked diagnostic ZIP and 20 input files, then updates the owned stack
with two m7i-flex.large VMs, a Lambda function and supporting resources. The
request/ownership/artifact files are saved before mutation so duplicate submissions
are refused or resolved by inspecting the same named stack. Unknown/failed stack
updates require inspection rather than automatic destructive retry.

Both VMs are in the frozen subnet/AZ, each with a 30 GiB gp3 disk. Their network
interfaces have public addresses for outbound bootstrap/SSM, but no public inbound
rules. Port 8080 is accepted only from the driver security group and requires a
generated bearer token. The token stays in Secrets Manager, not public outputs.
Lambda uses the SDK invoke path, not a public Function URL. Lambda is Python 3.12,
x86_64, 2048MB, timeout 120 seconds, 2048MB ephemeral storage. No reserved
concurrency is claimed; the upcoming driver is serial.

EC2 runs the exact public Python image digest recorded by the build, mounting the
same deployment ZIP's code/native libraries. The EC2 SQL container is capped at
2 CPUs/2048MiB; both execution cores use 2 DuckDB threads/1536MB query budget.
This diagnostic container cap is a new control relative to the original uncapped
native EC2 process, not a claim to replay identical historical host conditions.
The separate runtime adapter records CPU user/system time and returns version,
source hashes and cgroup metadata on noop; it preserves the built core/entry/SQL
files verbatim. Lambda's managed runtime and processor allocation still differ
from EC2 and must be measured, not assumed equal from thread counts.

No benchmark SQL is executed by deployment or bootstrap. Bootstrap downloads and
hash-verifies the package, installs Docker and starts the private server. Runtime
health checks import DuckDB but do not execute TPC-H queries. Initial service
readiness is separate from CloudFormation EC2-instance creation success.

Inspect status (about 5–15 seconds, no SQL):

```bash
python -m evaluation.sql.duckdb_overhead_aws status \
  --state-dir results/sql-aws-overhead
```

Wait for UPDATE_COMPLETE and both SSM agents Online. Detailed bootstrap readiness
and replay are next steps after the user sends this output. These commands do not
silently start a benchmark workload.

AWS usage applies to both VMs, disks, public IPs, Lambda, Secrets Manager, S3 and
logs. Cleanup support is prepared before launch. Collect reports before cleanup:

```bash
python -m evaluation.sql.duckdb_overhead_aws cleanup \
  --state-dir results/sql-aws-overhead
# After reviewing the exact owned stack/resources and preserving results:
python -m evaluation.sql.duckdb_overhead_aws cleanup \
  --state-dir results/sql-aws-overhead --apply
python -m evaluation.sql.duckdb_overhead_aws status \
  --state-dir results/sql-aws-overhead
```

The apply command checks stack/bucket ownership, empties only the owned bucket and
requests CloudFormation deletion. It retains local files. Poll deletion to
completion and verify recorded resource absence before claiming charges stopped.
The helper does not delete previous experiments, default VPCs or unrelated IAM.

Offline tests cover private network rules, fixed code/package references, shell
and embedded Python syntax, request ordering, ownership rejection, safe cleanup
preview, failed object deletion and runtime CPU timing. Actual AWS deployment is
performed by the user command above, not by the assistant's mocked tests.


## Application readiness after UPDATE_COMPLETE and SSM Online

The user reports the owned stack UPDATE_COMPLETE and both server and driver SSM
agents Online. No benchmark SQL has been submitted. Check actual readiness
(typically 20–90 seconds, up to about 3 minutes):

```bash
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

The check reads each VM bootstrap marker, records logs when incomplete, starts a
separate runtime-inspection container, verifies the frozen core/entry/query and
manifest hashes, and checks Python patch version, DuckDB and boto3 versions. It
checks authenticated private service health and all 20 S3 object sizes/SHA metadata.
The driver also checks Lambda's complete ZIP hash/configuration and invokes one
noop for runtime/source verification. This is not a TPC-H query or benchmark
observation; retain its native report separately from the measured study.

Readiness results are written under reports/readiness in the owned bucket and
results/sql-aws-overhead/readiness locally. No resource configuration changes or
benchmark queries occur. This does warm/import runtime components, so future
measurement must explicitly retain/label its own initial samples. A successful
CloudFormation/SSM command is not enough: require Both applications ready: True.
Incomplete bootstrap, wrong hashes/versions, inaccessible service and failed noop
remain failures/unknowns; do not launch SQL until inspected. Inspection processes
are separate from the later measured driver process.


## First controlled S3 profiling study

The user confirmed Both applications ready: True. Readiness evidence verifies
Python 3.12.16, DuckDB 2.0.0, boto3 1.43.123 and the frozen source/input hashes.
The EC2 container has cpu.max=200000/100000 and memory.max=2147483648. Lambda
reports 2048MB and two visible CPUs but does not expose the same cgroup quota
files. Visible CPU/thread counts do not establish equal CPU entitlement. Python
build dates differ despite matching patch versions; full runtime strings remain
preserved. This is a diagnostic cohort, not an identical historical runtime.

Start once (typically under a minute to submit; about 5–10 minutes in background):

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead \
  --run-id s3-profile-01 \
  --repetitions 10
```

The study is serial, with one request in flight. It uses Q6/Q1/Q12/Q3/Q21 and four
cells per query: EC2/Lambda, profiling off/on. There are 11 cycles: one initial
cycle (20 calls) is retained as excluded warmup, followed by ten measured cycles
(200 calls). Query order is deterministically shuffled; path/profile order rotates
and reverses across cycles. Actual cold/initial markers and native initialization
reports remain recorded, rather than assuming all post-warmup calls are warm.

Reference answers are exported from DuckDB's built-in official SF1 answer table
on the host. They are validated after each timed request with the benchmark's
numeric tolerances; no SF1 regeneration/reference computation occurs on the driver.
An invalid answer or failed/unknown request stops the study, preserves the attempt
and submits no more queries. The SDK's automatic query retries are disabled.

The host checkpoints submission before SSM, and the driver checks a global active
job plus an immutable job directory before launching one systemd unit. Do not
resubmit a recorded start. A failed/unknown job must be inspected before any new
study. Local unit tests use mocked cloud calls, not live query replays.

Check progress (usually 5–20 seconds):

```bash
python -m evaluation.sql.duckdb_overhead_replay status \
  --state-dir results/sql-aws-overhead --run-id s3-profile-01
```

After state=complete, collect and summarize (typically 5–20 seconds, then under a
second; no query submission):

```bash
python -m evaluation.sql.duckdb_overhead_replay collect \
  --state-dir results/sql-aws-overhead --run-id s3-profile-01
python -m evaluation.sql.duckdb_overhead_replay summarize \
  --state-dir results/sql-aws-overhead --run-id s3-profile-01
```

Per-request records contain complete answers, all shared phase timings, client
request-to-full-response-read latency, process user/system CPU time, environment
markers and native Lambda REPORT text when returned. Validation, persistence and
periodic report uploads are outside request timing. Function invocation uses SDK
LogType=Tail; EC2 uses authenticated private HTTP. Those protocol differences are
part of the client remainder, which must not be called isolated network time.

The summary separates excluded initial/cold samples and reports warm per-cell
means, with all stages retained in JSON. Profiling setup/collection time is
reported separately; profiling can also affect SQL execution time. Upload publishes
status after records, so a complete status does not precede its final raw records.
Files live under results/sql-aws-overhead/runs/RUN_ID and reports/diagnostic in the
owned bucket. Source/settings hashes and raw metadata support later inspection.

The first study tests whether asymmetric profiling explains part of the gap and
whether a gap remains with identical instrumentation. Local-file, noop/protocol
and CPU-allocation treatments depend on these results and are not claimed complete.
Do not treat this serial diagnostic as a burst/scaling comparison or a matched
hardware test across EC2 and Lambda.


## First study results and allocation treatment

s3-profile-01 completed with 220/220 validated answers. All 200 post-initial
observations were warm (10 per query/backend/profile cell). No automatic retries.
With profiling off on both paths, Lambda is still slower:

| Query | EC2 client ms | Lambda client ms | Client gap ms | SQL-stage gap ms |
|---|---:|---:|---:|---:|
| q6 | 637.8 | 865.4 | 227.6 | 101.3 |
| q1 | 569.9 | 1111.9 | 541.9 | 406.8 |
| q12 | 1272.9 | 1507.7 | 234.9 | 106.4 |
| q3 | 1170.7 | 1434.5 | 263.8 | 123.5 |
| q21 | 2257.6 | 2678.4 | 420.9 | 282.3 |

Profiling increases Lambda mean client latency by about 15–51 ms depending on
query in this cohort; it is not the main explanation for the remaining warm gap.
These are descriptive sample means, not confidence intervals. Some profiling
wall-time differences are noisy or negative in individual stages.

The full raw stage breakdown shows about 69–73 ms extra Lambda httpfs loading,
18–30 ms extra connection-close time, and about 18–23 ms extra client time outside
the application handler. That remainder includes wrapper/platform/protocol work,
not isolated network delay. The larger component varies by query: Q1 SQL is about
804 vs 397 ms while whole-wrapper CPU time is about 742 vs 695 ms. This is
consistent with less effective CPU parallelism or more waiting, not proof of CPU
quota alone. SQL timings still include S3 reads.

Next, change only Lambda's configured allocation to 3008 MiB via CloudFormation.
DuckDB's query budget remains 1536MB and its thread count stays two. Source ZIP,
input files, VM properties and request schedule remain fixed. Extra Lambda
allocation changes CPU/network resources as well as memory; it is not a CPU-only
intervention. Per-second billing can change. Local-file controls may still be
needed to distinguish storage/network from execution-resource effects.

```bash
python -m evaluation.sql.duckdb_overhead_aws memory \
  --state-dir results/sql-aws-overhead --memory-mib 3008
python -m evaluation.sql.duckdb_overhead_aws status \
  --state-dir results/sql-aws-overhead
# After UPDATE_COMPLETE:
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
# After Both applications ready: True:
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id s3-profile-3008-01 \
  --lambda-memory-mib 3008 --repetitions 10
```

The allocation update typically submits in 5–15 seconds and completes in about
30–90 seconds. Status/readiness/replay durations remain as above. The helper
requires all recorded studies to be collected and complete before changing
allocation, refuses source/template drift, snapshots before/after templates and
invalidates readiness until rechecked. It changes only Function.MemorySize in the
existing CloudFormation template. There is no redeployment of the measured core
and no VM resizing/replacement. Do not run the original deploy command again for
this treatment. An allocation of 2048 can be restored with the same memory command.

The replay records and verifies requested/live allocation and the unchanged full
Lambda ZIP hash before any query. Old 2048 summaries have an explicit documented
baseline fallback; no old observations are relabelled. Compare this new treatment
with the preserved baseline after collection, not by overwriting baseline files.


## 3008 MiB result and next storage-access control

s3-profile-3008-01 completed successfully with 220 validated answers and no retained
cold samples. With profiling off, Lambda SQL times changed from 2048 to 3008 MiB:
Q6 566.4 -> 507.6 ms, Q1 803.9 -> 518.1 ms, Q12 1164.7 -> 1176.3 ms,
Q3 1043.0 -> 997.7 ms, Q21 2243.5 -> 2293.0 ms. The EC2 control stayed broadly
stable. Extension loading fell from about 142–146 to 72–73 ms, now close to EC2.
This identifies allocation-sensitive stages, especially Q1 and extension loading.
It does not establish CPU alone as the cause: CPU/network resources can both
change with Lambda allocation, and the SQL stage still includes S3 reads.

The next controlled study interleaves S3 and preloaded local Parquet at the same
3008 MiB allocation, with profiling off on both backends. It uses the same 20 input
file bytes and the same DuckDB runner/entry/SQL/native wheels. Local mode already
exists in that core; only the thin runtime adapter needs a new verified preload
control and CPU-model metadata. No query connection or result cache is introduced.

Install the adapter revision (usually 2–5 minutes; no benchmark SQL):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

The refresh refuses uncollected/incomplete studies. It snapshots the old/new ZIP
and templates, verifies the core source hashes, changes only the Lambda code key
through CloudFormation, and applies the same adapter file through SSM to existing
VMs. Allocation, input manifests, SQL core, Python/native dependencies, VM IDs and
image remain unchanged. It briefly restarts the private SQL service. It does not
run SQL or preload the dataset; those preparations are explicit in the next study.
The native base ZIP remains archived on each VM, while the execution package's
adapter file is separately revised and hash-verified. A replaced/rebuilt VM must
receive this revision again and pass readiness before measurement.

Readiness now verifies the adapter hash too. Runtime metadata adds the CPU model,
selected instruction-set flags, environment identity and cgroup counters where
available; process peak RSS is recorded alongside per-request CPU time. None of
these should be treated as billing memory or a guaranteed CPU entitlement.

After Both applications ready: True, start the storage-access control once:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id local-s3-3008-01 \
  --lambda-memory-mib 3008 --study local-vs-s3 --repetitions 10
```

Allow about 3–6 minutes. It preloads and SHA-256-verifies all Parquet files on each
backend outside the measured SQL requests, then runs 220 serial requests: 20
initial samples and 200 measured samples, ten per query/backend/access-mode cell.
Order rotates/reverses and query order is deterministically shuffled. All ordinary
queries use profiling off. The local-cache preparation marker verifies the manifest
identity and file sizes on later calls, avoiding repeated transfer/hash overhead.

If Lambda changes environment or cache preparation is needed during a measured
request, that call is preserved and explicitly excluded from warm-latency means;
there is no automatic query replay to replace it. Client time includes any such
preparation; core SQL timing excludes it. Warm local-file queries perform no S3
reads or httpfs initialization. Preload responses retain runtime/hardware metadata,
and the full S3/local dataset semantics remain validated against official answers.

Use the usual status/collect/summarize commands with run ID local-s3-3008-01.
Compare SQL stages and whole-handler CPU time, not just total latency. This tests
the remote-access path as a whole, not a pure network measurement: local storage,
OS caches and filesystem behavior differ. If a local execution gap persists,
CPU/hardware/runtime differences remain candidates. Earlier cohort CPU-model
metadata was not recorded and cannot be retroactively assumed identical.


## Local-file allocation results and thread control

Completed cohorts `local-s3-3008-01` and `local-s3-2048-01` each contain
220 validated requests: 20 initial requests and 200 retained samples. All retained
local samples were warm with a verified input cache. Local SQL means, milliseconds:

| Query | EC2 (2048 cohort) | Lambda 2048 MiB | Lambda 3008 MiB |
|---|---:|---:|---:|
| Q6 | 71.9 | 143.9 | 89.8 |
| Q1 | 183.8 | 379.7 | 244.0 |
| Q12 | 100.0 | 205.9 | 131.3 |
| Q3 | 136.0 | 261.7 | 167.4 |
| Q21 | 342.8 | 754.3 | 479.6 |

EC2 local means in the 3008 cohort were within approximately 2% of those above.
Increasing Lambda allocation reduced local SQL time by 36–38%. Observed aggregate
process CPU seconds per wrapper wall second were approximately 1.84 for EC2,
1.13 for Lambda 2048 and 1.62 for Lambda 3008. These measure CPU use, not assigned
CPU quota. The allocation treatment changes several platform resources; it does
not independently isolate CPU. Exposed processor models differ, and their
instruction flags do not establish which instructions DuckDB executed.

The local-file gap rules out S3 access as the sole explanation. It does not prove
CPU allocation is the only cause: hardware, runtime and filesystem differences
remain. Peak process RSS was roughly 330 MiB; no RAM exhaustion was observed.
Client minus application-handler time was roughly 20 ms on Lambda and 2–5 ms on
EC2. This residual includes wrapper, platform and transport work, not pure network.

To test parallel scaling, install the recorded thread-control Python revision:

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead --thread-control
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

Allow 2–5 minutes for the revision and 20–90 seconds for readiness. The revision
updates the diagnostic runner and entry point on both backends. SQL text, native
wheels, Parquet bytes and resource allocations remain fixed; original build and
completed run evidence remain preserved. The active artifact records revised
source hashes. These commands execute no benchmark SQL.

After both applications report ready, with Lambda still at 2048 MiB:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id threads-local-2048-01 \
  --lambda-memory-mib 2048 --study threads --repetitions 10
```

Allow approximately 1–3 minutes after submission. There are 220 serial calls,
20 initial and 200 measured: five queries, two backends, one/two DuckDB threads,
ten retained samples per cell. All use local verified Parquet and profiling off.
Preloading is outside measured SQL; cache misses and cold starts are retained and
excluded from warm means. No query is automatically retried.

Use status, collect and summarize with `--run-id threads-local-2048-01` as above.
The summary reports SQL elapsed time, process CPU used specifically during SQL,
and one-to-two-thread speedup for each backend. SQL CPU timings overlap SQL wall
time and must not be added to it. Their ratio is observed CPU use during SQL.
Raw results also retain input/output block, major-fault and context-switch deltas.
One-thread results can still differ because hardware and scheduling differ; a
thread setting alone does not guarantee a full physical core.


## Thread-treatment evidence and remaining controls

Both `threads-local-2048-01` and `threads-local-3008-01` completed with
220 validated calls each; 20 initial calls were excluded. All 200 retained calls
in each study were warm with a verified local input cache. The treatments show:

| Query | EC2 1→2 thread speedup (3008 cohort) | Lambda 2048 speedup | Lambda 3008 speedup |
|---|---:|---:|---:|
| Q6 | 1.236 | 0.993 | 1.422 |
| Q1 | 1.180 | 1.063 | 1.569 |
| Q12 | 1.265 | 1.020 | 1.517 |
| Q3 | 1.237 | 1.001 | 1.469 |
| Q21 | 1.325 | 1.043 | 1.535 |

Lambda one-thread times barely changed across allocations. Lambda two-thread
SQL times improved 32–33% at 3008 MiB. EC2 remained stable. This interaction
strongly supports limited usable parallel CPU capacity at 2048 MiB. It is not a
direct measurement of AWS's assigned CPU quota. One-thread Lambda remained
slower and consumed more CPU time, so allocation alone does not explain the gap.

Saved `sql_resources` from all retained samples in the 3008 thread study show
zero filesystem input/output blocks and zero major faults during SQL execution.
These process counters support cached execution; they do not measure hardware
cache misses or establish identical memory bandwidth. The exposed CPU model and
instruction flags do not prove a specific instruction set caused the difference.

Install the additional CPU-only and minimal-request controls (2–5 minutes), then
check readiness (20–90 seconds):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead --controls
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

These update diagnostic Python code on existing resources without submitting
benchmark SQL. Existing TPC-H SQL, inputs, native dependencies and allocations
are fixed. Keep all completed run directories and revision snapshots.

After readiness, with Lambda at 3008 MiB, submit once:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id controls-3008-01 \
  --lambda-memory-mib 3008 --study controls --repetitions 20
```

Allow approximately 2–5 minutes. This is 210 serial requests, ten excluded
initial samples and twenty measured samples in each of ten cells:

- `cpu_scan`: generate 20 million integers in a fresh in-memory DuckDB table,
  then sum a fixed modular-arithmetic expression; one/two threads on EC2/Lambda.
- `cpu_group`: generate 10 million integers in memory, then group into 32 buckets
  and compute counts and a modular sum; one/two threads on EC2/Lambda.
- `minimal`: return a fixed integer without opening a DuckDB connection, reading
  the manifest, accessing Parquet or gathering per-request runtime metadata;
  both backends. The existing authentication and transport paths are retained.

Table generation is recorded as setup and excluded from SQL timing. CPU controls
load no extensions and access neither Parquet nor S3. They probe a different
workload from TPC-H; they cannot explain every TPC-H operator by themselves.
Reference answers use independent integer formulas and exact validation. Requests
are rotated/reversed across backends/thread settings; raw cold flags, counters,
initial samples and failures are retained. There are no automatic retries.

Collect and summarize as usual with run ID `controls-3008-01`. The summary stores
client/app/wrapper/SQL elapsed time, SQL user+system CPU, observed CPU/wall ratio,
response sizes, client min/max/p95, HTTP serialization time where available,
and Lambda native duration where returned. Raw records also separate time until
response headers, response-body reading and JSON decoding. Header time includes
service execution; it is not time spent only on the network. JSON decoding is
outside the original client-request timer, consistently with earlier studies.

A minimal-request result measures the combined request path. Subtracting app
or provider duration does not isolate network latency, AWS queueing, scheduling,
authentication or SDK overhead. No application-level experiment here establishes
CPU frequency, instructions executed, or a specific microarchitectural cause.
These limitations must accompany the eventual attribution report.


## SMT topology and operator-profile investigation

The read-only topology collection at `topology/20261126T205655544512Z` records
AWS `CoreCount=1, ThreadsPerCore=2` for both m7i-flex.large instances. Host and
server-container CPU 0 and 1 share package/core IDs and thread-sibling list 0–1.
The server container allows both CPUs and has `cpu.max=200000 100000`.
Therefore two vCPUs do not mean two separate cores for this EC2 configuration.
SMT shares core resources; this is consistent with, but does not alone prove the
cause of, the weak synthetic two-thread speedup. Do not describe these as two
independent physical cores or infer Lambda's physical topology from this result.

Install exposed-topology and full operator-profile instrumentation (2–5 minutes):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead --operators
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_topology \
  --state-dir results/sql-aws-overhead --readiness
```

Readiness takes about 20–90 seconds, includes one Lambda noop, and executes no
benchmark SQL. The last command reads only locally saved readiness and prints
EC2/Lambda CPU affinity, exposed sysfs/proc topology, model and cgroup CPU limit.
Missing counters are unavailable, not evidence of unlimited CPU. Lambda guest
core/sibling IDs cannot establish physical host core sharing. Updates preserve
existing TPC-H/control SQL, inputs, native dependencies and resource allocations.

After both applications are ready, with Lambda at 3008 MiB, submit once:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id operators-3008-01 \
  --lambda-memory-mib 3008 --study operators --repetitions 5
```

Allow approximately 3–6 minutes. There are 192 serial requests: 32 excluded initial
samples and 160 measured samples (five per cell). Queries are the two in-memory
CPU controls and local-Parquet TPC-H Q1 and Q21, each on EC2/Lambda, one/two threads,
profiling off/on. Input preparation is outside timed SQL, all answers are validated,
and raw cold/cache-miss samples are retained and excluded from warm means. There
are no automatic retries or replacement samples. This is a diagnostic cohort;
five samples per cell do not establish broad platform performance distributions.

Use the usual status, collect and summarize commands with this run ID. Summary
JSON retains each profiling/thread condition and operator tree. `operators.md`
contains mean operator timers and rows when plan structure/extra_info are stable.
It also compares EC2/Lambda plan signatures for each query/thread count; different
or varying plans require inspection before comparing individual operator paths.
Raw profiles retain optimizer/planner details, operator cardinalities and memory/
temporary-storage counters provided by DuckDB. Full profiles are returned only
for local/memory queries, avoiding storage credential details from HTTP logs.

DuckDB 2.0 JSON uses an `operator` array with `type`, `timing` and children.
These internal timers can aggregate parallel work and must not be treated as
additive wall-time components or as OS CPU measurements. Profile-on timing also
includes profiling effects; use matched profile-off samples for baseline latency.
OS user/system CPU remains separately measured with getrusage. Exposed cgroup
`cpu.stat` deltas are captured over the SQL interval where available. These refer
to the group and do not independently reveal Lambda's physical allocation.


## Operator findings and hardware-counter availability

`operators-3008-01` completed all 192 calls valid in 85.1 seconds. The 160 retained
samples had no cold/cache exclusions. All eight cross-backend plan comparisons
(four queries × two thread counts) matched operator structure and extra_info.
During the measured SQL intervals EC2 exposed no cgroup CPU throttling; Lambda
cgroup counters were unavailable. Profiling changed SQL elapsed means by less
than approximately 3% in this cohort.

Representative one-thread profiling-on operator timers, milliseconds:

| Query | Operator | EC2 | Lambda |
|---|---|---:|---:|
| CPU scan | Expression projection | 118.087 | 302.933 |
| CPU grouping | Hash grouping | 55.116 | 173.995 |
| Q1 | Hash grouping | 87.224 | 202.877 |
| Q21 | Main large hash join | 69.989 | 152.462 |

This locates large differences in arithmetic and hash processing with matching
captured plans. It does not establish a particular CPU instruction set, frequency,
cache behavior or physical host cause. Internal operator timers remain distinct
from OS CPU and SQL elapsed measurements.

The saved readiness topology shows EC2's one-core/two-SMT-thread layout. Lambda
exposes two different guest core IDs in proc, without sysfs topology or cpu.max.
That virtual layout does not prove physical host core allocation.

Before attempting instructions/cycles attribution, test counter access explicitly.
The adapter-only update keeps the current runner, SQL, inputs, allocations and
native dependencies fixed (2–5 minutes); readiness takes 20–90 seconds:

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_capabilities \
  --state-dir results/sql-aws-overhead
```

The last command takes approximately 20–60 seconds. It submits no SQL, changes
no privileges/settings and installs no tools. From the existing driver it invokes
the owned EC2/Lambda diagnostic adapters once each. Both current source/package
and input hashes are checked. Raw reports are saved under `counter-capabilities/`.

The Linux x86-64 perf_event_open interface is used for calling-thread user-mode
cycles, instructions and software task clock. Each counter is opened disabled,
enabled around a tiny fixed Python loop, disabled, read with enabled/running-time
fields and closed. Only the calling thread is observed; there is no host-wide
counting. Error numbers and unsupported environments are retained as evidence.
A counter is usable only if it both ran and returned a positive count. These tiny
loop values are capability checks, not SQL benchmarks, simultaneous IPC measures,
frequency estimates or cross-platform performance comparisons. Permissions and
PMU virtualization can limit access; availability is not inferred from CPU flags.

The ABI, permission behavior and counter semantics are described in the
[Linux perf_event_open manual](https://man7.org/linux/man-pages/man2/perf_event_open.2.html).
If both environments expose usable hardware counters, a later treatment can attach
counters to SQL worker threads. If Lambda denies access, preserve that limitation
and avoid claiming cycles/instructions or effective clock measurements.


## Counter-access result and bounded native fallback

The probe saved at `counter-capabilities/20261126T221432232512Z` returned EPERM
for cycles, instructions and software task clock on both backends. EC2 reported
perf_event_paranoid=4; Lambda reported 2. These establish denied access in these
application environments, not the absence of underlying counters. No privileges
or kernel settings were changed. Changing EC2 permissions would not establish
equivalent Lambda counter access. Do not report measured IPC, hardware cycle
counts or effective core frequency from this experiment.

The next fallback is a small dependency-free native calibration library. Its
C source is `evaluation/sql/duckdb_overhead_native.c`; arithmetic/division and
pointer-chasing functions call neither DuckDB nor libc. Build flags target generic
x86-64 and disable compiler loop vectorization/unrolling. One compiled library is
intended for both backends, with SHA-256 identity checked, to avoid per-machine
compiler/ISA differences. This is a separate calibration, not a modification of
TPC-H SQL or a direct measurement of its instruction path. It can distinguish
patterns of native arithmetic and memory-access performance without proving a
particular frequency, cache-level latency, virtualization mechanism or cause.

Build locally with Docker (approximately 1–3 minutes, depending on package
installation/network speed):

```bash
python -m evaluation.sql.duckdb_overhead_native_build \
  --state-dir results/sql-aws-overhead \
  --output-dir results/sql-aws-overhead/native-build-01
```

This uses the original pinned Lambda Python build image. GCC/binutils are
installed only inside a disposable build container; no AWS credentials are
forwarded. Output includes compiler version, complete flags, source/library hashes,
ELF dynamic metadata, disassembly and status. The builder rejects dynamic library
dependencies and checks 60 results against independent Python arithmetic/affine
references. It refuses an existing output directory to preserve build evidence.
The local smoke is not a cloud measurement and creates no AWS resources. Inspect
`NATIVE_CALIBRATION_READY` and the build status before deployment or measurement.


## Native calibration deployment and measurement

The local build `native-build-01` completed with 60 independent small-reference
checks. Its library SHA-256 is
`334d498f1c4aa32baf71dc345c92ae3e69fdc7029fe79017e617db33b678142a`.
Compiler, flags, ELF metadata and disassembly remain in that build directory.

Install this recorded calibration into the existing diagnostic package
(approximately 2–5 minutes), then check readiness (20–90 seconds):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead \
  --native-build results/sql-aws-overhead/native-build-01
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

The revision adds `calibration.so`, its recorded metadata and the native Python
helper, and updates the adapter. Existing DuckDB wheels, TPC-H SQL/data, VMs and
Lambda allocation remain fixed. ZIP and per-file hashes are recorded; source,
manifest and existing native files are checked before replacement. Guest copy
hashes and readiness check all three calibration files on both VMs and Lambda.
The new calibration is distinct from the original frozen native DuckDB package.

After readiness, submit once (approximately 1–3 minutes):

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id native-3008-01 \
  --lambda-memory-mib 3008 --study native --repetitions 10
```

The serial design has 110 calls: ten excluded initial samples and ten retained
samples per backend/case. Each timed loop is single-threaded. Cases are 50 million
arithmetic recurrence steps, 10 million dependent integer-division steps, and
2 million dependent pointer accesses at working sets of 32 KiB, 1 MiB and 64 MiB.
These are working-set sizes, not claims about particular physical cache levels.

Library load, hashing, allocation, full buffer initialization and destruction are
outside timed native work. No DuckDB connection, SQL, S3 access, profiling or
hardware counters are used. The Python adapter still uses the original invocation
paths; native elapsed/CPU intervals exclude those paths. OS page-fault/input-block
and context-switch deltas are retained. There are no automatic retries.

Each response includes exact library/helper/metadata hashes and an output checksum.
Full pointer-chase checksums use independent affine exponentiation. Full arithmetic
and division checksums are generated locally from the shared binary after its 60
independent small-reference checks; they are not independent large-run oracles.
Native generic code avoids per-backend SIMD dispatch and external-library calls,
but it does not prove which instruction path the DuckDB SQL operators used.

Use status, collect and summarize with run ID `native-3008-01` as usual. The summary
reports native elapsed and CPU time, CPU/wall ratio, nanoseconds per loop step,
setup cost, major faults and input blocks, plus Lambda/EC2 elapsed ratios. These
are empirical calibration latencies, not measured cycles, frequency, pure memory
latency or a quantitative decomposition of original TPC-H execution.


## Native results and equivalent-expression SQL treatment

`native-3008-01` completed 110/110 valid calls. All 100 retained samples were warm,
with zero major faults and filesystem input blocks during native work. Means:

| Native case | EC2 ms | Lambda ms | Lambda/EC2 |
|---|---:|---:|---:|
| Arithmetic | 91.809 | 97.925 | 1.067 |
| Dependent integer-division loop | 46.207 | 113.840 | 2.464 |
| Pointer chase 32 KiB | 3.104 | 3.319 | 1.069 |
| Pointer chase 1 MiB | 12.266 | 16.635 | 1.356 |
| Pointer chase 64 MiB | 274.981 | 224.669 | 0.817 |

The saved disassembly contains 64-bit `div %r8` in sebs_division, alongside
multiply/add/loop instructions. Therefore ns/step is a dependent-loop measurement,
not isolated division latency or cycles. The division loop has a much larger gap
than the ordinary arithmetic loop. The largest memory working set is faster on
Lambda, so these results do not support a uniform CPU or memory slowdown. They do
not prove which instructions DuckDB's arithmetic/hash operators executed.

To test whether equivalent SQL rewrites change the gap, install the expression
controls (2–5 minutes), then check readiness (20–90 seconds):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead --expressions
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

The existing native calibration library/metadata/helper, DuckDB wheels, TPC-H
queries/data and resource allocations stay fixed. Only diagnostic runner/entry
source is revised, with old/new hashes and ZIPs preserved. No benchmark SQL is
submitted by the update/readiness commands.

After both are ready, with Lambda at 3008 MiB, start once:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id expressions-3008-01 \
  --lambda-memory-mib 3008 --study expressions --repetitions 10
```

Allow approximately 1–3 minutes. The study runs 176 serial calls, sixteen excluded
initial samples and ten retained samples in each of sixteen cells: four expressions,
two backends, profiling off/on, always one DuckDB thread. All inputs are a freshly
prepared in-memory table of integers `0 <= i < 20000000`; preparation is timed
separately from SQL. Neither Parquet nor S3 is used. Fixed query pairs sum:

- `i % 32` versus `i & 31`, exact for these nonnegative integers.
- `i % 97` versus `i - (((i * 11335171421) >> 40) * 97)`.

For the second pair, write `97 * 11335171421 = 2^40 + 61`. On the fixed range,
`20000000 * 61 < 2^40` and the intermediate multiplication fits signed BIGINT.
The reciprocal quotient error is smaller than `1/97`, so the integer shift yields
floor(i/97) and the remainder is exact. This is not a general rewrite for arbitrary
negative or large BIGINT inputs. Local verification checks zero row mismatches
over every one of the twenty million inputs, and independent cycle-sum formulas
give exact reference totals of 310000000 and 959998845 for the respective pairs.

Use status/collect/summarize with run ID `expressions-3008-01`. Exact results,
raw operator profiles, OS CPU and cgroup/resource deltas are retained. Summary
reports per-backend original/rewrite speedups and Lambda/EC2 SQL elapsed ratios,
using profiling-off samples. `operators.md` retains diagnostic operator timers;
profiling effects must be assessed separately. No failed/cold sample is silently
replaced and there are no automatic retries.

A changed gap would establish sensitivity to the SQL expression treatment. It
would not by itself prove a particular DuckDB instruction sequence, CPU model
mechanism, or explanation of all TPC-H join/aggregation performance.


## Guest CPU family, model and stepping

The metadata adapter now preserves `/proc/cpuinfo` vendor_id, cpu family,
model, stepping and microcode in addition to the existing brand/topology fields.
Missing values remain null; a generic brand is not used to infer a model number.
Read the current guest identity without SQL:

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
python -m evaluation.sql.duckdb_overhead_topology \
  --state-dir results/sql-aws-overhead --readiness
```

Allow 2–5 minutes for the adapter revision and 20–90 seconds for readiness; the
last command reads only local saved readiness. Existing query/native code,
inputs, allocation and completed results remain fixed. Readiness invokes one
Lambda noop, without benchmark SQL. These are guest-reported identifiers and
may be masked by virtualization. They do not establish actual clock frequency
or physical host sharing. An adapter update can replace the Lambda environment;
new identity metadata must not be retroactively assigned to earlier runs without
matching execution-environment evidence.


## Complete operator coverage for Q6, Q3 and Q12

Detailed Q1/Q21 profiles exist in `operators-3008-01`. The additive
`operators-remaining` study covers only Q6, Q3 and Q12. It uses the existing
profile-capable deployed code and changes neither the Lambda artifact nor VM
service. Existing readiness remains valid; no deployment update is needed.

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id operators-rest-3008-01 \
  --lambda-memory-mib 3008 --study operators-remaining --repetitions 5
```

Allow approximately 1–3 minutes. The design has 144 serial calls: 24 excluded
initial samples and 120 measured calls (five per query/backend/thread/profile
cell). Each real TPC-H query runs from the same verified local Parquet inputs,
with one/two DuckDB threads and profiling off/on on both backends. This covers
scan/filter/expression/sum work in Q6, joins/grouping/top-N in Q3, and joins/
conditional counting/grouping in Q12. Use the actual profiles to establish the
chosen physical operators rather than inferring them only from SQL syntax.

Collect and summarize using this run ID, as above. Raw profiles and operator
rows go to `summary.json` and `operators.md`; the summary includes six cross-backend
plan comparisons. Prior study query sets and summaries remain unchanged. These
are query profiles, not isolated single-operator experiments. They locate hotspots
for a subsequent targeted control; they do not by themselves establish a physical
CPU cause. Keep profiling-off baselines and assess profiling overhead separately.


## Remaining-query profile result and scan-path control

`operators-rest-3008-01` completed 144/144 valid requests. All 120 retained
samples were warm/cache hits, and all six cross-backend captured plans matched.
Single-thread profiling-on representative operator timers, milliseconds:

| Query/operator | EC2 | Lambda |
|---|---:|---:|
| Q6 Parquet scan with pushed-down predicates | 85.201 | 120.329 |
| Q3 large scan | 106.839 | 151.205 |
| Q12 large scan | 83.099 | 127.242 |
| Q12 separate filter | 14.898 | 26.556 |

The scan path has the largest absolute operator-timer differences in these
queries. This does not identify pure disk, decompression, decoding or instruction
cost: a scan includes several activities and operator timers are diagnostic.

The next treatment compares the same SQL and needed columns over verified local
Parquet versus fresh materialized in-memory DuckDB tables. Materialization is
setup work outside SQL timing. It also changes storage layout/statistics and can
change physical plans; this is not an isolated compression-codec comparison.

Install the diagnostic revision (2–5 minutes) and run readiness (20–90 seconds):

```bash
python -m evaluation.sql.duckdb_overhead_refresh \
  --state-dir results/sql-aws-overhead --scan-paths
python -m evaluation.sql.duckdb_overhead_aws ready \
  --state-dir results/sql-aws-overhead
```

Existing TPC-H SQL, Parquet values/files, native dependencies, calibration library
and resource allocations stay fixed. Only diagnostic Python code changes. No
benchmark query is submitted during this update/readiness. After both are ready:

```bash
python -m evaluation.sql.duckdb_overhead_replay start \
  --state-dir results/sql-aws-overhead --run-id scan-paths-3008-01 \
  --lambda-memory-mib 3008 --study scan-paths --repetitions 5
```

Allow approximately 2–4 minutes. There are 144 serial calls, 24 excluded initial
samples and five measured samples per query/backend/storage/profile cell. Q6,
Q3 and Q12 use one DuckDB thread, profiling off/on and the fixed 1536 MB budget.
Materialized mode reads only referenced columns into fresh DuckDB memory tables;
all projected values and SQL semantics are retained. Both modes derive from the
same SHA-256-verified local Parquet objects. No S3 reads occur inside timed SQL.

The runner rejects observed preparation spill or query temporary-storage spill.
It checks temporary files around the query and peak temporary bytes when profiled.
SQL CPU, major-fault and filesystem input-block counters remain recorded. Full SF1
local checks passed official answers for all six query/mode combinations with zero
reported temporary spill. These are offline checks, not cloud performance results.

Collect and summarize using run ID `scan-paths-3008-01`. Summary includes setup,
complete client time and SQL time, because materialization moves work into setup
rather than eliminating it. It reports Lambda–EC2 SQL gaps and ratios by storage
path and compares captured plans between backends within each path. `operators.md`
retains operator timers. Inspect plan/layout changes before attributing any gap
reduction specifically to Parquet decoding or decompression. No sample is
silently replaced, and queries are not automatically retried.

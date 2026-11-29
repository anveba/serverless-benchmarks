# Distributed SQL through SeBS on AWS

This is a fixed-plan, Starling-inspired benchmark, not a reproduction of the
Starling engine or its published performance. It reuses benchmark 710, its TPC-H
Parquet input and DuckDB stage SQL. No new database server is required.

## Completed evaluation and cleanup — 2026-11-29

AWS native SeBS Lambda execution, distributed EC2 up to 32 physical workers,
and single 16-/32-vCPU EC2 execution with multiple DuckDB threads are validated
for Q6/Q1/Q12 at SF10. The final report covers 72 configurations with three
observations each and separate S3 request diagnostics for every configuration.
All 134 final owned-resource cleanup checks passed; these deployments are deleted.
Local results and archived cloud reports remain available.

Read the [current handoff](../handoff/SQL_PARALLEL_HANDOFF.md) and
[complete aggregate cost/latency tables](../handoff/results/sql-parallel-aws-costs.md)
for final findings and limitations. The commands below document the workflow;
old deployment plans and caches do not refer to live resources. Reproduction
requires fresh state/resources. No provisioning is needed to review results.

## Execution and comparisons

`sql-parallel` uses native SeBS Lambda library triggers. One complete logical
query is timed from the coordinator before submitting its first task until its
final rows arrive. This includes invocation, barriers, serialization, S3 reads
and intermediate writes, merging and coordinator checkpoint overhead. Validation
runs afterwards, outside query timing. The coordinator is the machine running
SeBS: use a cloud driver for final transport-sensitive comparisons.

A single Lambda function deployment handles all tasks, with separate invocations
scaling concurrently up to the configured worker limit. A worker count is an
invocation concurrency limit, not a guarantee of that many execution environments.

- `single`: the unchanged whole-query SQL in one invocation.
- `parallel`, one worker: partial stage plus merge, measuring distributed-plan overhead.
- `parallel`, 2/4/8/16/32 workers: the same stages with more concurrent invocations.
- Q6 filters files and sums partial revenues.
- Q1 combines grouped sums and counts; averages use global sums/counts.
- Q12 hash partitions both tables, joins corresponding partitions, then merges counts.

Input files are assigned once, round-robin, without rewriting input data. Effective
map task count is bounded by the number of files. Q12 table partitioning stages
currently run sequentially with barriers; pipelining and straggler replication are
not implemented. Empty join partitions are skipped. These are algorithm choices
and must be recorded when interpreting latency.

All variants use the same configured function allocation, explicit DuckDB thread
count, memory budget and profiling setting. More workers increase aggregate
resources. This is a scale-out experiment, not an equal-total-resource comparison.
Each invocation opens a fresh DuckDB connection and disables its external file
cache. OS, service and environment caches can still be warm. No warmup, query
retries or forced cold starts are added. Variant order rotates between repetitions;
this does not eliminate cache effects or substitute for independent repetitions.

## First run

Requirements: Docker/WSL integration, the repository virtual environment, AWS
credentials in the shell running SeBS, and permission to create the ordinary SeBS
Lambda/IAM/S3 deployment. Do not paste credentials into chat or configuration.

First run the offline checks (usually seconds, no cloud usage):

```bash
python -B -m unittest tests.test_sql_parallel tests.test_sql_workload tests.test_sql_query tests.test_sql_azure
```

Create a local smoke configuration without modifying the tracked example:

```bash
python - <<'PY'
import json
from pathlib import Path
config = json.loads(Path('configs/sql-parallel-aws.example.json').read_text())
config['experiments']['sql-parallel'].update(workers=[1, 2], repetitions=1)
Path('configs/sql-parallel-aws.json').write_text(json.dumps(config, indent=2) + '\n')
PY
```

Set a valid SeBS execution role in `deployment.aws.resources.lambda-role` if your
account requires an existing role. The blank example uses SeBS role creation.
Use a separate cache to avoid changing earlier experiment deployments.
The following creates/uploads data and deploys one Lambda, then submits Q6 three
ways: whole-query, distributed one-worker, distributed two-worker (six invocations).
Allow roughly 5–15 minutes for the first image build/deployment; query execution
at SF1 should be much shorter. This is an estimate, not a timeout guarantee.

```bash
unset SEBS_SQL_SCALE_FACTOR
sebs experiment invoke sql-parallel \
  --config configs/sql-parallel-aws.json \
  --deployment aws \
  --cache cache-sql-parallel-aws \
  --output-dir results/sql-parallel-aws-smoke
```

Do not rerun the command against the same output directory. `status.json` records
completion or failure. A timeout can mean a task executed remotely even though
the coordinator did not receive the result. Inspect saved evidence before any
new attempt; no automatic resumption or query replay is supported.

Progress in a second terminal (read-only, immediate):

```bash
cat results/sql-parallel-aws-smoke/sql-parallel/status.json
```

Collect native reports without submitting SQL, then summarize saved results
(usually seconds to a few minutes; CloudWatch reports can arrive late):

```bash
sebs experiment process sql-parallel \
  --config configs/sql-parallel-aws.json \
  --deployment aws \
  --cache cache-sql-parallel-aws \
  --output-dir results/sql-parallel-aws-smoke
python scripts/sql_parallel_summary.py \
  results/sql-parallel-aws-smoke/sql-parallel
```

## Evidence and remaining work

Each output directory contains the input manifest and schedule (`trace.json`),
per-task responses/object keys and intermediate output bytes (`tasks.json`), complete-query timing and validation
(`runs.json`), status, and standard SeBS invocations/provider reports. Failures stop
subsequent stages/queries; already submitted tasks in the current stage are drained
and saved. Coordinator recording v2 appends one compact `task-journal.jsonl`
record per task under the result lock, including the response and complete native
invocation/billing payload. Journal write/lock time remains inside stage timing;
full accumulated JSON snapshots are written only between logical queries or on
failure, outside query timing. The trace identifies v2 so earlier full-history
checkpoint studies are not pooled with these measurements.

A closed journal line preserves evidence across coordinator process failure;
there is no fsync/power-loss guarantee. A hard kill can leave a truncated final
line: retain complete lines plus the last full snapshots, inspect missing or
unknown outcomes, and do not resubmit automatically. Normal failures drain the
stage and finalize the standard snapshots. The cloud supervisor mirrors complete
journal lines and collection includes the journal alongside the standard files.

Profiling defaults off in this experiment, consistently across variants. Read
request counters and bytes are then unknown, not zero. Profile-on diagnostic runs
must use separate output directories and not be mixed into baseline timings.
All stage results, including intermediate uploads, count toward native function
usage. Summary prints GB-seconds only when every task has native billed duration
and memory. GB-seconds are not dollar costs: S3 GET/PUT/storage, coordinator cost
and verified regional pricing still need separate accounting before cost claims.

Intermediate objects are retained beneath the benchmark output prefix and unique
`sql-parallel/run-*` paths, with actual keys saved in task responses. Interrupted
uploads may have no recorded response. Retain local evidence; remove the dedicated
SeBS deployment's resources after collecting results. Use the existing resources
cleanup preview and cleanup commands with this dedicated cache/config. Do not
remove an earlier study's bucket or share this cache with unrelated experiments.

The completed study ran Q6/Q1/Q12 at SF10 through native AWS SeBS and compared
single EC2, distributed EC2 and larger single VMs. The tracked suite has three
repetitions and workers through sixteen; set `workers` to `[1, 2, 4, 8, 16, 32]`
explicitly to reproduce the final scaling matrix. The managed-service/Athena
comparison is separate future work. See the handoff for selected campaign IDs;
initial smoke/checkpoint studies are not pooled with the final study.

## Efficiency and cold/warm reporting

Defaults include 16 workers. Worker counts are capped by input file count for
scan tasks, and are concurrency caps, not guarantees of distinct environments.
The summary writes JSON and Markdown tables including mean latency, speedup,
billed GB-seconds per logical query and `compute_efficiency`:

`speedup / (GB-seconds per query / single-Lambda GB-seconds per query)`.

Higher is better; 1 matches the baseline latency-compute product. This is an
explicit tradeoff metric, not a dollar saving or complete cost estimate. Invocation
charges, S3 operations/storage and coordinator costs are excluded. Missing billing
or invalid/incomplete answers suppress the efficiency score.

A separate warm-only table uses the warm single-Lambda baseline and warm native
usage. A complete query counts as warm only if every task is known warm; any cold
task classifies the query as containing a cold start, and unknown flags are kept
separate. This does not control data cache state. Results with only two warm
repetitions are preliminary and should show their sample counts.

## Lambda dollar-cost report from saved AWS prices

The offline `evaluation.sql.parallel_cost_report` helper prices every recorded
partial/partition/join/merge invocation, including native billed initialization,
using saved AWS Price List API evidence. It checks x64/us-east-1, reconciles native
GB-seconds with billed milliseconds and memory, rejects incomplete campaigns,
and requires every task/native invocation to be accounted for exactly once.
It never invokes a query or calls AWS. Example after collecting prices:

```bash
python -m evaluation.sql.parallel_cost_report \
  --prices results/sql-parallel-aws-costs/20261128T201758Z \
  --runs results/sql-parallel-aws-sf10-q6/sql-parallel \
  --runs results/sql-parallel-aws-sf10-q1-q12/sql-parallel \
  --output-dir results/sql-parallel-aws-costs/20261128T201758Z/report
```

Replace the pricing path with the actual saved snapshot. JSON and Markdown
reports include all-observation and warm-only Lambda USD/query, relative Lambda
cost and speedup divided by relative Lambda cost. The snapshot's effective dates,
SKUs, prices and hashes of native input evidence are recorded. Values are gross
first-tier list-price comparisons, excluding credits/free tier and taxes, not an
invoice. Rate selection currently supports x64 in us-east-1 only.

S3/CloudWatch/network/coordinator charges remain excluded. Profile-off historical
runs do not contain exact S3 GET counts; output bytes are not a substitute for
request counts. Do not label this subtotal full system cost. SF1 smoke, failed
16-worker submissions and other studies outside the supplied input directories
are not included in this selected-study comparison or silently folded into it.

## Reuse the owned diagnostic EC2 server for a whole-query baseline

`evaluation.sql.parallel_ec2 preflight` verifies the old diagnostic stack's owner,
instance/profile membership, running/SSM status, current native Lambda allocation,
local ZIP versus Lambda CodeSha256 and SF10 input HEAD identities. Example:

```bash
python -m evaluation.sql.parallel_ec2 preflight \
  --foundation-dir results/sql-aws-overhead \
  --cache cache-sql-parallel-aws \
  --runs results/sql-parallel-aws-sf10-q6/sql-parallel \
  --runs results/sql-parallel-aws-sf10-q1-q12/sql-parallel \
  --state-dir results/sql-parallel-aws-ec2
```

After reviewing the saved preflight, install on those existing owned machines:

```bash
python -m evaluation.sql.parallel_ec2 install \
  --state-dir results/sql-parallel-aws-ec2
python -m evaluation.sql.parallel_ec2 install-status \
  --state-dir results/sql-parallel-aws-ec2
```

Allow approximately 2–5 minutes for staging, IAM propagation and installation.
Installation grants only input-prefix GetObject and access to the exact native
Lambda on the existing EC2 role. Artifacts are written under the old diagnostic
bucket's `artifacts/sql-parallel/` namespace; readiness reports use `reports/`.
No new VMs, security-group rules or secrets are created. The original diagnostic
service is stopped to reuse port 8080; its files/unit are retained. A separate
`sebs-parallel.service` uses `/opt/sebs-parallel`, the exact native Lambda ZIP,
the pinned diagnostic Python image, 3008 MiB container memory and two EC2 vCPUs.
DuckDB uses the recorded 1536 MB and two-thread settings. This is not a claim of
equal CPU capacity or identical Python builds across Lambda and EC2.

Private HTTP requires the existing bearer secret. The service is serial and
refreshes instance-role credentials before each request, while calling the native
`function.handler` directly with a single selected query. It does not implement
public ingress. Readiness authenticates private health, hashes package members,
checks container limits and all input HEAD identities, and checks native Lambda
CodeSha256. It submits no SQL and does not invoke Lambda.

The installer saves `install.json` before mutation and saves SSM dispatch IDs.
Repeated `install` does not resubmit. `install-status` is read-only in AWS; it
fetches server/driver reports, including failures. Inspect a failed/unknown install
before attempting recovery. An installer failure after stopping the old service
may leave it stopped; inspect the recorded unit state before restoring it.

The added inline policy name/document and exact role are retained in install.json.
Before removing the original diagnostic stack at campaign cleanup, remove this
added inline policy (only after checking it still matches the recorded policy)
to avoid leaving an unmanaged policy on the role. If preserving the original
study's service, stop the new service and restart `sebs-overhead.service` after
collecting all new results. Do not run both query services concurrently on port
8080. Baseline query replay and distributed EC2 workers are subsequent steps;
installation itself is a zero-query checkpoint.

## Whole-query paired cloud-driver baseline

After both native applications report ready, run Q6/Q1/Q12 three times through
each of EC2 and Lambda, with the same cloud driver, data and native SQL code:

```bash
python -m evaluation.sql.parallel_ec2_replay start \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id single-baseline-01 \
  --repetitions 3
python -m evaluation.sql.parallel_ec2_replay status \
  --state-dir results/sql-parallel-aws-ec2 --run-id single-baseline-01
python -m evaluation.sql.parallel_ec2_replay collect \
  --state-dir results/sql-parallel-aws-ec2 --run-id single-baseline-01
python -m evaluation.sql.parallel_ec2_replay summarize \
  --state-dir results/sql-parallel-aws-ec2 --run-id single-baseline-01
```

Expected duration is roughly 3–6 minutes for 18 whole-query requests: nine EC2,
nine Lambda. Query order rotates and backend order alternates. There are no
warmup requests, automatic query retries, distributed stages or additional VMs.
The client timer ends after reading the complete response body; JSON parsing and
validation are outside it. Driver SDK clients are reused, with retries disabled.
This is a separate cloud-coordinator study: do not pool its client latencies with
the earlier WSL-coordinator study. Parallel Lambda runs on the cloud driver are
a subsequent comparison, as are distributed EC2 workers.

Previously validated SF10 answer rows are reused, with reference-trace hashes
checked and answer-file provenance retained. No local TPC-H regeneration or SQL
reference query runs during the measured replay. The driver verifies native
package/allocation and input ETags/sizes before and after execution, and checks
that the EC2 query counter increased by exactly the expected number. Raw results,
provider REPORT billing, startup flags, stage times and driver/runtime metadata
are preserved. Lambda function error payloads are omitted because they can expose
SQL credentials; native REPORT billing is retained. Unknown transport outcomes
stop the run and are never silently retried.

`start` records intent and SSM command IDs locally. The remote driver uses a job
lock, active-run record and unique directory. A duplicate or unresolved run cannot
be submitted silently. `status` and `collect` perform only read-only AWS calls;
`summarize` reads local files. EC2 first-request and Lambda cold-start flags are
different conditions; the summary exposes them separately and notes that cache
state is not controlled. Native Lambda usage alone is not total EC2/driver/S3 cost.

If the original simultaneous install hit S3 access propagation, the guarded
`parallel_ec2 resume-install` reuses staged artifacts and retains the old reports.
If the driver accepted the old health endpoint before the service switch, the
fixed installer waits for the expected package identity; `parallel_ec2 verify-driver`
rechecks only that known failed driver readiness without restarting the server.
Run `install-status` afterwards before submitting queries.

## Native SeBS coordinator on the existing AWS driver

Parallel Lambda evaluation uses the native SeBS CLI, `SqlParallel` experiment,
`AWS.LibraryTrigger`, `ExecutionResult` and `Result` classes. The cloud-driver
helpers only stage source/configuration, start commands and collect files. They
must not replace Lambda stage execution with a second coordinator implementation.

The native CLI supports attachment to a frozen existing function/input:

```bash
sebs experiment invoke sql-parallel \
  --config attached-config.json \
  --attachment attachment.json \
  --output-dir new-output-directory
```

`--attachment-check-only` validates metadata without invoking queries. Attachment
mode bypasses deployment/storage initialization, rejects code/storage updates,
checks the AWS account, code hash, runtime/allocation, recorded concurrency budget
and S3 input identities, and reuses the benchmark's native validator with frozen
previously validated answer rows. It does not generate TPC-H data or run local
reference SQL. No static AWS credentials are copied: the native library trigger
uses the driver's refreshable IAM role through a narrow invocation context.
Normal deployment-mode SeBS behavior remains available without `--attachment`.

Prepare the native coordinator on the existing driver:

```bash
python -m evaluation.sql.parallel_sebs_driver prepare \
  --state-dir results/sql-parallel-aws-ec2 --workers 1 2 4 8
python -m evaluation.sql.parallel_sebs_driver status \
  --state-dir results/sql-parallel-aws-ec2
```

Allow approximately 3–8 minutes for the first isolated virtual environment setup.
This stages a whitelisted source archive (no Git metadata, credential files,
results or caches), an attachment, configuration and pinned coordinator dependency
versions under `/opt/sebs-parallel/native`. The AWS-only coordinator dependency
set includes the framework's CLI/statistics requirements; unrelated cloud SDKs
are not installed. Installed versions and source SHA256 are recorded. The
preparation invokes only `--attachment-check-only`, so it submits zero SQL and
makes no Lambda deployment or input-data changes. Server service files and the
old diagnostic controller environment remain unchanged.

Preparation records its SSM command and report key before submission and refuses
silent duplicate preparation. Status only reads AWS metadata/reports. Keep the
`native-sebs/prepare.json`, source/configuration snapshots and ready report locally.
The prepared workers are explicit: use up to eight while the effective Lambda
quota is ten; only include sixteen once the actual regional quota permits it.

### Refresh a failed native-coordinator attachment check

Exported source archives have no `.git` directory. Source-layout detection now
also recognizes this project's pyproject, systems configuration and benchmark
directory, so resource lookup does not incorrectly look under `sebs/benchmarks`.
This path is tested against an actual Gitless source archive.

For a recorded failed, zero-query preparation, preserve the isolated environment
and refresh only the source, attachment and configuration:

```bash
python -m evaluation.sql.parallel_sebs_driver refresh \
  --state-dir results/sql-parallel-aws-ec2 --workers 1 2 4 8 16
python -m evaluation.sql.parallel_sebs_driver status \
  --state-dir results/sql-parallel-aws-ec2
```

The helper archives the failed local evidence, reads the actual Lambda account
quota and function reservation, and rejects worker counts above that budget.
It refreshes the attachment's concurrency snapshot, requires unchanged dependency
requirements, reuses the installed virtual environment and invokes only the native
SeBS attachment check. It submits no SQL and makes no Lambda deployment or EC2
service changes. Allow roughly 1–3 minutes. Subsequent attachment failures retain
the CLI stderr in the readiness report instead of reporting only a generic error.

## Launch native parallel SeBS queries from the cloud driver

Once native coordinator status reports `ATTACHMENT_READY`, use its saved worker
configuration (including 32 after actual quota approval) without reinstalling:

```bash
python -m evaluation.sql.parallel_sebs_driver start \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id sf10-cloud-32-01 --repetitions 3
python -m evaluation.sql.parallel_sebs_driver status \
  --state-dir results/sql-parallel-aws-ec2 --run-id sf10-cloud-32-01
python -m evaluation.sql.parallel_sebs_driver collect \
  --state-dir results/sql-parallel-aws-ec2 --run-id sf10-cloud-32-01
python scripts/sql_parallel_summary.py \
  results/sql-parallel-aws-ec2/native-sebs/runs/sf10-cloud-32-01/collected/sql-parallel
```

With Q6/Q1/Q12 and 1/2/4/8/16/32 distributed workers, three repetitions comprise
63 complete-query cases including the single-Lambda control. Expect roughly
10–25 minutes. AWS usage applies. The host checks actual concurrency and freezes
source-member hashes, configuration and attachment before starting the driver.
No Lambda deployment, input regeneration, extra VM, warmup or automatic retry is
performed. Every native `LibraryTrigger` invocation preserves its inline provider
REPORT as in WSL execution; `invocations.json` is a standard SeBS result.

The supervisor executes exactly `sebs experiment invoke sql-parallel --config ...
--attachment ... --output-dir ...` using the prepared source/venv. It does not
invoke Lambda or implement SQL stages itself. It mirrors native status, trace,
tasks, runs, invocations and logs to the existing reports bucket every few seconds.
These supervisor uploads are instrumentation costs, distinct from query S3 traffic.
A telemetry upload error does not kill or replay a query already running. Duplicate
or unresolved run IDs are rejected by local records and a remote job lock.

`status --run-id` displays both supervisor and native SeBS status. Only a complete
supervisor and complete/validated native run constitute a finished comparison.
After collection, existing native summary and Lambda cost-report helpers work on
the `collected/sql-parallel` directory. The earlier whole-query EC2 baseline is a
separate cloud-driver study, not a distributed EC2 worker fleet. SeBS invocation
framework overhead is included in the native latency; do not silently pool client
latencies from different coordinators or invocation harnesses.


## Recheck coordinator overhead with incremental recording

Keep previous campaigns unchanged. Refresh only the native coordinator source
(the Lambda package, data, worker plans and allocations are reused):

```bash
python -m evaluation.sql.parallel_sebs_driver refresh \
  --state-dir results/sql-parallel-aws-ec2 \
  --workers 1 2 4 8 16 32
python -m evaluation.sql.parallel_sebs_driver status \
  --state-dir results/sql-parallel-aws-ec2
```

Allow 1–3 minutes; no SQL is submitted. Once ready, launch a separate campaign:

```bash
python -m evaluation.sql.parallel_sebs_driver start \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id sf10-incremental-01 \
  --repetitions 3
```

Allow approximately 10–25 minutes for 63 logical queries. Do not resubmit. Use
status/collect with that run ID, then the existing SQL parallel summary command.
`checkpoint_s` now measures incremental journal writes; `recording_s` includes
result insertion and journal writes. Neither sum is additive with stage wall
time because recording overlaps other workers. The last-response tail measures
the end of each stage after the last invocation response. Comparing warm samples
reduces cold-start mixing but does not establish equal S3/data-cache conditions.


## Owned VM and infrastructure price evidence

Collect current EC2 allocations, attached volume metadata and public list-price
catalogs with the read-only helper (approximately 1–3 minutes, no SQL or cloud
changes):

```bash
python -m evaluation.sql.parallel_cost_evidence \
  --state-dir results/sql-parallel-aws-ec2 \
  --output-dir results/sql-parallel-aws-costs/infrastructure
```

Timestamped evidence preserves server and driver separately. The query-server VM
is the provisioned alternative; the driver is a shared research coordinator. Do
not charge an otherwise unused comparison server to the Lambda alternative.
Allocation costs over query duration, fixed observation windows, and complete
campaign uptime are different cost scopes. LaunchTime alone does not establish
billable uptime. Historical profile-off S3 GET/HEAD counts remain unknown; rates
and intermediate object counts alone cannot produce complete request costs.


## Offline EC2 comparison and periodic-arrival cost model

After collecting the allocation/pricing snapshot, generate the report locally:

```bash
python -m evaluation.sql.parallel_comparison_report \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id sf10-incremental-01 \
  --prices results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z \
  --output-dir results/sql-parallel-aws-costs/sf10-incremental-01/ec2-comparison
```

Use the actual timestamped price path. The report checks the package, input,
settings and baseline validation, then compares steady EC2 observations to warm
Lambda observations from separate campaigns. This is preliminary cross-campaign
evidence (2–3 observations), not an interleaved paired test.

EC2 active-window cost is a prorated allocation of an already-running server,
not the price of launching/stopping a VM for each query. Periodic-arrival tables
model an always-on EC2 server at fixed intervals and use the measured Lambda
warm compute/invocation subtotal. Rare arrivals may cause cold starts; an
arrival-dependent cold-start model has not been measured here. S3, network, logs
and authentication remain outside
these backend subtotals. Shared coordinator allocation is shown separately and
can be added to both alternatives for the same observation window. Equal-cost
intervals are scoped backend-subtotal equalities, not complete-cost break-even
claims. The current EC2-hosted SeBS coordinator incurs fixed cost while running;
this experiment does not establish a fully serverless end-to-end coordinator.


## S3 request-accounting diagnostic

The opt-in `s3-accounting: true` setting requires `profile: true` and `httpfs`.
It enables DuckDB HTTP logging before view creation so Parquet metadata reads
are included, and counts S3 SDK API calls, HTTP attempts and per-attempt status
codes. This includes multipart upload operations and transfer-thread retries.
Only aggregate methods/operations/statuses are returned; request URLs, object
keys in HTTP logs, authorization headers and raw SDK responses are not exported.
Intermediate object keys remain in the usual benchmark task evidence.

Run from the local SeBS CLI with the existing dedicated cache:

```bash
sebs experiment invoke sql-parallel \
  --config configs/sql-parallel-aws-s3.example.json \
  --deployment aws \
  --cache cache-sql-parallel-aws \
  --output-dir results/sql-parallel-aws-s3-01
```

Allow approximately 5–10 minutes including package rebuild/deployment. This
updates the existing Lambda package and submits 12 logical query cases at SF10:
Q6/Q1/Q12, each single-Lambda plus distributed 4/8/32-worker execution, once.
It is a new accounting diagnostic; do not combine its profiled latency or billed
compute with the profile-off performance campaign as if they were measured
simultaneously. Historical request costs remain unknown, and a single diagnostic
is not an arrival-dependent cold-start model.

The old cloud-driver attachment deliberately retains its old package hash and
will refuse further runs after this update. Re-freeze the package explicitly if
more cloud-driver comparisons are needed. Existing evidence is retained.

Inspect `results/sql-parallel-aws-s3-01/sql-parallel/status.json` for progress;
failed stages stop without query retry. Returned `s3_requests` is per query for
single invocations and per stage task for distributed invocations. HTTP attempt
counts are not automatically billable counts: missing HTTP responses, errors,
retry statuses and coverage mismatches must be inspected before pricing.
Shared input/output storage duration, logging, networking, coordinator usage and
EC2-side request accounting remain separate evidence requirements.


Price the successful diagnostic request counts and generate a separately labeled
cross-campaign subtotal model entirely offline:

```bash
python -m evaluation.sql.parallel_s3_report \
  --diagnostic results/sql-parallel-aws-s3-01/sql-parallel \
  --performance results/sql-parallel-aws-ec2/native-sebs/runs/sf10-incremental-01/collected/sql-parallel \
  --prices results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z \
  --output-dir results/sql-parallel-aws-costs/s3-accounting-01
```

The S3 counts are observed in the diagnostic, while the modeled subtotal adds
them to profile-off warm Lambda charges from another campaign. The sum is not a
measured historical total. Preserve diagnostic native charges separately. The
report reconciles PUT attempts with recorded output objects, rejects unmapped
SDK operations (including multipart pending pricing review), retries/errors and
counter mismatches, and uses saved first-tier us-east-1 S3 request prices. EC2
request usage, storage retention, data transfer, logging and coordinator costs
remain separate; successful request accounting alone is not complete cost.


## EC2-side S3 request diagnostic

After the Lambda S3 diagnostic succeeds, run the three native whole-query
controls on the existing server with the same instrumented ZIP and pinned
Python image. This stages artifacts beneath the owned diagnostic bucket and
`/opt/sebs-parallel/ec2-s3/<run-id>` and runs a separate disposable Docker
container (two CPUs, 3008 MiB memory, DuckDB 1536 MB/two threads). It does not
replace the running private service, resize/create a VM, or invoke Lambda.
Tracked cloud runs must be complete, the cached ZIP must match the current
Lambda hash, input object identities are checked, and answers use the preserved
validated references. Control HEADs/artifact downloads/report uploads are outside
the native per-query counters.

```bash
python -m evaluation.sql.parallel_ec2_s3 start \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id ec2-s3-01
python -m evaluation.sql.parallel_ec2_s3 status \
  --state-dir results/sql-parallel-aws-ec2 \
  --run-id ec2-s3-01
```

Allow approximately 2–4 minutes, including staging. Submit once: Q6/Q1/Q12 each
run once, serially. There is no query warmup or retry; SDK behavior is counted.
The detailed final report is uploaded after the container exits; status can show
running without per-query progress. On completion, collect with the same module's
`collect` command and run ID. Diagnostic timings are not replacement baseline
latencies. A failed dispatch/unknown outcome must be inspected, not resubmitted.


## Distributed EC2: approved capacity cap and preflight

The main comparison is capped at eight query-worker VMs, reusing the existing
server as worker 1 and the existing driver as coordinator. Seven additional
`m7i-flex.large` VMs are planned. Worker counts are 1/2/4/8. Each worker executes
one native task at a time with two DuckDB threads, a 1536 MB DuckDB limit and a
3008 MiB container limit. This does not establish equal Lambda CPU capacity.

Generate a read-only AWS preflight and reviewable cluster template:

```bash
python -m evaluation.sql.parallel_ec2_cluster preflight \
  --foundation-dir results/sql-parallel-aws-ec2 \
  --state-dir results/sql-parallel-aws-ec2-cluster \
  --cache cache-sql-parallel-aws \
  --max-workers 8
```

Allow approximately 1–3 minutes. It verifies the owned live VMs/role, current
Lambda ZIP, SF10 input identities, server AMI, same-AZ instance offering, public
bootstrap route and conservative vCPU quota headroom for seven extra VMs. It
freezes the package locally and writes `plan.json`, `template.json` and
`preflight.json`. No SQL, VM creation, IAM changes or network-rule changes occur.
An offering/quota check does not reserve capacity.

The separate cluster stack is designed to own only its new VMs/root disks, an
8081 ingress rule restricted to the existing driver security group, and a scoped
read/write policy for its unique intermediate-data prefix on the existing role.
It references the existing server/profile/groups as external resources. Delete
this cluster and its worker services before deleting the shared foundation.
The frozen original private service and previous results are preserved; cluster
stages use a separate authenticated endpoint. No distributed-EC2 measurements
have been collected yet. Provisioning and bootstrap are separate from application
installation and query submission.


After reviewing a successful preflight, provision the reviewed seven additional
VMs (existing server and driver are retained):

```bash
python -m evaluation.sql.parallel_ec2_cluster launch \
  --state-dir results/sql-parallel-aws-ec2-cluster
python -m evaluation.sql.parallel_ec2_cluster status \
  --state-dir results/sql-parallel-aws-ec2-cluster
```

Allow approximately 5–10 minutes for CloudFormation, SSM and Docker bootstrap.
At the saved rates, the seven new VMs add approximately $0.73/hour including
their disks/public IPv4; eight workers plus the retained driver total about
$0.94/hour before other charges. These are list-rate allocation estimates.
Provisioning uses an owned separate stack, named-IAM capability for its scoped
policy, a stable request token and a recorded submission intent. Repeated launch
does not create another fleet or update the template. Unknown create outcomes
are inspected using status, rather than resubmitted automatically.

Status checks stack ownership/template identity and SSM connectivity, then
submits read-only bootstrap probes (no SQL) to all eight workers. Run status
again after roughly 30 seconds to read probe results. Completed not-ready
bootstrap probes may be repeated; no benchmark queries are retried. Once every
worker reports READY, install the native stage applications as a separate step.
Provisioning alone does not install the stage HTTP service or submit SQL.


## Installing private native stage services

Once all eight workers report bootstrap READY, install the frozen stage service:

```bash
python -m evaluation.sql.parallel_ec2_cluster install \
  --state-dir results/sql-parallel-aws-ec2-cluster
python -m evaluation.sql.parallel_ec2_cluster install-status \
  --state-dir results/sql-parallel-aws-ec2-cluster
```

Allow approximately 2–5 minutes. The installation stages the frozen ZIP, runtime
adapters and per-worker immutable configs in the existing owned artifact bucket,
then dispatches installation to the existing eight VMs. It does not invoke Lambda
or run benchmark SQL. Each service is a single-slot authenticated HTTP server on
private port 8081. It executes only fixed query/stage IDs from the native package,
with frozen table keys or intermediate keys scoped to the owned cluster prefix.

Worker 1's old `sebs-parallel.service` is stopped to release its allocation; its
unit and files remain. The new `sebs-sql-cluster.service` and container use a
separate owned path. Two-vCPU, 3008 MiB container and 1536 MB DuckDB limits are
explicit; profile and S3 accounting default off for the performance study.

Readiness checks verify every package member, input object identities and worker
config/runtime hashes, followed by an authenticated driver-to-worker GET probe.
GET health calls execute no benchmark SQL. Once all worker reports are ready,
`install-status` submits the driver probe; check again after about 30 seconds.
The final expected message is `All worker applications and private driver access
ready: True`. Failed or ambiguous installations must be inspected using saved
receipts and reports, not blindly resubmitted. No query experiment has run yet.


## Distributed EC2 query runs

After worker and private-driver readiness is true, run the fixed six-case smoke:

```bash
python -m evaluation.sql.parallel_ec2_cluster smoke \
  --state-dir results/sql-parallel-aws-ec2-cluster \
  --run-id smoke-01
python -m evaluation.sql.parallel_ec2_cluster run-status \
  --state-dir results/sql-parallel-aws-ec2-cluster \
  --run-id smoke-01
```

Allow about 1–3 minutes for single-VM and two-VM Q6/Q1/Q12, once each. Submit
once. The AWS-only adapter dispatches private HTTP tasks to the existing native
worker services; it extracts the exact `split_files`, `parallel_query` and
`schedule` functions from SeBS rather than reimplementing the SQL stage plans.
No Lambda orchestration path is added. Each stage uses at most one task per VM.
Full output snapshots and report uploads occur outside logical-query timing;
per-task append journals remain included, matching the incremental recording
policy. Task HTTP/JSON and S3 intermediate handling remain inside timing.

On completion, collect and summarize with the same run ID:

```bash
python -m evaluation.sql.parallel_ec2_cluster collect \
  --state-dir results/sql-parallel-aws-ec2-cluster --run-id smoke-01
python -m evaluation.sql.parallel_ec2_cluster summarize \
  --state-dir results/sql-parallel-aws-ec2-cluster --run-id smoke-01
```

The main profile-off study is a separate explicit launch after successful smoke:

```bash
python -m evaluation.sql.parallel_ec2_cluster start \
  --state-dir results/sql-parallel-aws-ec2-cluster \
  --run-id scaling-01 --workers 1 2 4 8 --repetitions 3
```

Allow about 5–10 minutes for 45 logical queries including whole-query controls,
three fixed queries and distributed 1/2/4/8 VM variants. Status, collect and
summarize use the same commands with `scaling-01`. No automatic query warmup or
retry is performed. First service use is reported separately from steady samples;
it is not equivalent to a Lambda cold start or controlled data-cache condition.
Fresh driver health checks verify all worker identities before/after each run,
and per-worker application counters must reconcile exactly with recorded tasks.
Failed stages drain already submitted tasks and stop all subsequent stages and
queries. Unknown outcomes and failed campaigns require inspection before another
run; there is no automatic replay/resume.

All eight worker VMs remain provisioned even when fewer are active. Actual fleet
allocation costs must include the idle pool and coordinator over the observation
window. Right-sized per-configuration allocation curves are a separate model,
not the measured campaign invoice. Concurrent 16/32-task variants on eight VMs
are a later distinct experiment; the current adapter rejects oversubscription.


## Cost coverage across all measured configurations

Generate the combined offline report after collecting the 45-query EC2 sweep:

```bash
python -m evaluation.sql.parallel_four_way_costs \
  --cluster-dir results/sql-parallel-aws-ec2-cluster \
  --run-id scaling-01 \
  --prices results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z \
  --output-dir results/sql-parallel-aws-costs/four-way-sf10
```

This reads the saved EC2 and Lambda performance studies, Lambda/S3 and single-
EC2 S3 diagnostics, allocation inventory and price catalogs. Every measured
configuration gets a backend-cost row. EC2 rows model a right-sized busy pool;
Lambda rows price native billed compute/invocations. The real eight-worker sweep
allocation is separately computed over its full observation window, including
inactive workers and report/control gaps. Driver allocation is separate.

Periodic tables model serial arrivals at fixed intervals, not new sparse
measurements. This earlier report may contain N/A request costs: the subsequently
completed report below has separate S3 diagnostic evidence for all 72 cells.
Do not borrow Lambda request counts to claim measured EC2 usage. The combined known components are
cross-campaign models; storage retention, networking, logging, authentication,
provisioning/other idle time and invoice adjustments remain outside scope.
New-worker allocation uses the frozen template (same type, 30 GiB gp3 and public
IPv4 as the verified original server), rather than a claim of live billing data.


## Final 72-configuration report and cleanup

After collecting both larger-VM request diagnostics, regenerate the final report
locally (usually seconds, no AWS calls or SQL):

```bash
python -m evaluation.sql.parallel_complete_cost_report
```

This reads retained local evidence under `results/` and writes
`results/sql-parallel-aws-costs/complete-sf10/complete-cost-report.{json,md,csv}`.
It validates complete answers, environment/input/package identities, three
observations per configuration, request counters and saved prices. The final
handoff contains identity-free aggregate copies for review without local raw
state. S3 costs are cross-campaign modeled subtotals, not an invoice.

Cleanup stopped all owned compute first, archived report/billing evidence locally,
then deleted larger VMs, the physical-scale extension, the original worker cluster,
the manual scoped IAM grant, native SeBS deployment and shared study foundation
in dependency order. Final verification covers recorded instances, root disks,
interfaces, stacks, buckets, functions/logs, security groups, secret and owned IAM
resources. It retains the shared SeBS role and default network.

The completed verifier result is saved locally at
`results/sql-parallel-aws-cleanup/verification.json`; all 134 checks passed.
No further cleanup or live deployment is needed for this completed study. For a
fresh reproduction, cleanup helpers require matching ownership/evidence records;
do not substitute unrelated resource IDs or run deletion against another study.

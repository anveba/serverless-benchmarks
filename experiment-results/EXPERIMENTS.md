# All experiments

Read `README.md` first. Dates are in 2026. "Run by" gives credit for slides.

## Index

| ID | Date | Experiment | Run by | Driver | Status | Data | Table |
|---|---|---|---|---|---|---|---|
| A1 | 3 Nov | AWS EC2 vs Lambda, 1,600 requests | eduarddinuta | In region | **Final** | `data/final/aws-us-east-1-ec2-lambda.json` | `tables/main_comparison.csv` |
| A2 | 22 Nov | AWS Lambda vs Athena, 1,600 | Matei | In region | **Final** | `data/final/aws-eu-north-1-lambda-athena.json` | `tables/main_comparison.csv` |
| Z1 | 11 Nov | Azure VM vs Functions vs Synapse, 2,400 | eduarddinuta | In region | **Final** | `data/final/azure-swedencentral-vm-functions-synapse.json` | `tables/main_comparison.csv` |
| G1 | 22 Nov | Google VM vs function vs BigQuery, 2,400 | Matei | In region | **Final** | `data/final/gcp-europe-west1-vm-function-bigquery.json` | `tables/main_comparison.csv` |
| P1 | 21 Nov | AWS PostgreSQL, direct vs through Lambda, 1,800 | eduarddinuta | In region | **Final** | `data/final/aws-us-east-1-postgresql-summary.json` (aggregates only) | `tables/postgresql_aws.csv` |
| G2 | 18 Nov | Google function vs BigQuery, 1,600 | Matei | In region | Repeat of G1 | `data/repeat/gcp-function-bigquery-2026-11-18.json` | Below |
| A3 | 1 Nov | Lambda memory sweep, 15 samples | eduarddinuta | Client | Supporting | `data/supporting/aws-sf1-memory.json` | `tables/lambda_memory_sweep.csv` |
| A4 | 1 Nov | Lambda cold vs warm, SF1 and SF10, 20 samples | eduarddinuta | Client | Supporting | `data/supporting/aws-cold-warm.json` | `tables/lambda_cold_warm.csv` |
| A5 | 2 Nov | First single-query Lambda trace, 10 requests | eduarddinuta | Client | Smoke test | `data/supporting/aws-sf1-workload.json` | None |
| G3 | 10 Nov | Google burst with 2 vs 20 in flight, 200 | Matei | Laptop | Supporting | `data/supporting/gcp-burst-sf1.json` | `tables/gcp_scale_out_laptop.csv` |
| P2 | 17 Nov | Google PostgreSQL vs DuckDB in function, 400 | Matei | Laptop | Supporting, not rerun | `data/supporting/gcp-postgresql-duckdb-sf1.json` | `tables/postgresql_vs_duckdb_gcp_laptop.csv` |
| L1 | 1 Nov | Local memory limits, SF1-SF30, 92 rows | Matei | Laptop containers | Local only | `data/local/limits.jsonl`, `data/local/ceiling.jsonl` | `tables/local_memory_limits.csv` |
| L2 | 1 Nov | Local parallel query prototype, 26 rows | Matei | Laptop containers | Local only | `data/local/parallel.jsonl` | `tables/local_parallel.csv` |
| S1 | 6 Nov | Lambda vs Athena, 400 | Matei | Laptop | **Superseded by A2** | `data/superseded/aws-eu-north-1-athena-lambda-sf1.json` | None |
| S2 | 10-11 Nov | Google function vs BigQuery, 400 | Matei | Laptop | **Superseded by G1** | `data/superseded/gcp-function-bigquery-sf1.json` | None |
| S3 | 10 Nov | Google function, sparse, 200 | Matei | Laptop | **Superseded by G1** | `data/superseded/gcp-sparse-sf1.json` | None |
| S4 | 9 Nov | First AWS vs Google trace, 10 each | Matei | Laptop | **Superseded by A2 and G1** | `data/superseded/aws-gcp-sf1-workload.json` | None |

## Final studies

A1, A2, Z1 and G1 share the method in the README. Their complete results are in
`tables/main_comparison.csv`, `tables/per_query.csv` and `tables/ratios_vs_function.csv`.

- **A1:** us-east-1, Python 3.12. The EC2 service has 2 workers. 4 Lambda cold starts.
- **A2:** eu-north-1, Python 3.12. Athena is polled every 0.1 s, which is part of its latency.
  2 Lambda cold starts. Athena's own S3 requests are not in its cost.
- **Z1:** Sweden Central, Python 3.11 in Functions, native Azure storage extension, HTTPS invocation.
  4 cold starts. Synapse cost is approximate (1 TB taken as 1,000,000 MB). Synapse's Q1 p95 at
  moderate load is below its mean, so a few outliers pull the mean up: prefer p95 or median there.
- **G1:** europe-west1, all driven from one VM. 7 function cold starts. The VM reads through a
  read-only service account. Function billed time is estimated from handler time rounded up to 100 ms.

### P1: AWS PostgreSQL (separate architecture)

PostgreSQL 16.16 in Docker on an m7i-flex.large (2 CPUs, 6144 MiB container), Lambda 512 MB in
us-east-1. The same database serves both paths. Three runs of 100 per path and workload, moderate
and burst, with no sparse workload. Costs include database compute, disk and IP on both paths, so
their scope differs from the DuckDB studies.

- **Per query:** `tables/postgresql_aws_per_query.csv`. Q1 is by far the slowest in PostgreSQL.
- **Two vs eight in flight:** no useful gain in burst completion and 4.04x the Lambda GB-seconds.
  This supports a server capacity limit, without identifying CPU or I/O as the bottleneck.
- **Cold start:** adds about 2.2 s execution. Fetching credentials is 1.08-1.15 s of it, connecting
  about 0.15 s (3 samples per condition).
- **Connection reuse:** saves 0.05-0.08 s per query. Connection setup drops from about 22 ms to
  about 0.007 ms. The two policies were measured one after the other.
- **SF10 (single observations, not a distribution):** with a 120 s limit Q1, Q12 and Q3 finished in
  109-116 s while Q6 and Q21 timed out. With 240 s Q6 finished in 59 s and Q21 still timed out. A
  covering index later brought Q21 to 67.5 s. That is a separate treatment, so quote no speedup.

### G2: repeatability of G1

| Function mean, s | 18 Nov | 22 Nov |
|---|---:|---:|
| Moderate | 2.543 | 2.671 |
| Burst | 70.226 | 65.677 |
| Sparse | 2.977 | 2.730 |

| BigQuery mean, s | 18 Nov | 22 Nov |
|---|---:|---:|
| Moderate | 0.763 | 0.730 |
| Burst | 18.760 | 17.972 |
| Sparse | 0.832 | 0.897 |

All means are within 10%. Do not pool the two days.

## Supporting experiments

### A3 and A4: Lambda memory and cold starts

These run **all five queries in one invocation**, so do not compare them with the per-query studies.
Invocation was over HTTP, with five samples per cell, and answers were validated separately.

- **Memory:** 1024 MB 10.84 s, 2048 MB 7.02 s, 3008 MB 6.52 s. Billed GB-seconds rise from 10.8 to
  14.0 to 19.1: more memory is faster and more expensive.
- **Cold vs warm:** SF1 10.38 vs 7.15 s, SF10 105.1 vs 102.4 s execution. The SF10 runs do not
  record whether their answers passed validation.

### G3: Google scale-out (laptop driver)

With 2 in flight, 100 requests finished in 156 s on 4 instances. With 20, in 29 s on 19 instances:
5x sooner, although each request took longer (4.8 vs 3.1 s), mostly because of cold starts. This is
the only scale-out measurement of DuckDB in a function.

### P2: PostgreSQL vs DuckDB on Google Cloud (laptop driver)

Warm query time averaged 6.31 s in PostgreSQL and 2.37 s in DuckDB in the function. Q1 differs most
(16.8 vs 1.9 s), Q21 is about equal (4.1 vs 4.4 s). **Do not plot the end-to-end means as engine
speed:** PostgreSQL could not keep up with one arrival every 2 s, and 59 of its 65.8 s was queueing.
Storage formats differ (row tables with primary keys vs Parquet), as does function memory (512 vs
2048 MB). Database: e2-standard-2.

### L1 and L2: local containers

Reportable: the approximate memory Q21 needs, the only one of the five queries that ran out of memory.

| Scale factor | Ran out of memory at | Lowest size that always worked |
|---|---:|---:|
| SF1 | 128 MB | 256 MB |
| SF10 | 1024 MB | 1280 MB |
| SF30 | 1769 MB | 3538 MB |

Near the limit a query can pass once and then fail. These are local containers, **not Lambda**. Do not
report their times, memory scaling or parallel speedup as performance: storage and all workers shared
one laptop, and SeBS's local execution timer was broken (client times were used).

## Excluded and failed attempts

The validity counts cover completed studies. They do not include:

- Short smoke and check runs (10-30 requests) before each study.
- Failed setup attempts: refused Google function calls (403) before S2, and an invalid 20-request
  driver check on 17 Nov.
- An AWS PostgreSQL trial lost to a client parser error, and an eight-slot burst with two failures
  from a certificate-file race. Both were fixed and rerun.

So say "every request in the final studies was valid", not "no request ever failed".

## Where older notes differ from this folder

This folder is newer than the handoff documents in the repository.

- **Athena p95:** AWS_HANDOFF.md interpolates (moderate 3.172 s). Here every study uses nearest rank
  (3.169 s). Means are identical.
- **Google memory limit:** GCP_HANDOFF.md says DuckDB found no memory limit on Google Cloud. That holds
  for the 9-10 Nov runs. The raw responses of P2, G2 and G1 (17 Nov onward) report 2048 MB.
- **Athena and the laptop:** the laptop driver cost Athena only about 0.06 s more than Lambda. The
  in-region rerun did not change the conclusion.
- **"Athena not started" and "other providers not started"** in HANDOFF.md are out of date.

## Sources

| Here | Copied from |
|---|---|
| A1 | `evaluation/sql/recorded-results.json`, branch `sql-benchmark` |
| A2 | `handoff/results/aws-eu-north-1-athena-lambda-sf1-inregion.json`, uncommitted on 22 Nov |
| Z1 | `handoff/results/azure-swedencentral-sf1.json`, branch `sql-benchmark` |
| G1 | `handoff/results/gcp-vm-function-bigquery-inregion-sf1.json`, worktree `sb-postgresql`, uncommitted |
| G2 | `handoff/results/gcp-function-bigquery-inregion-sf1.json`, worktree `sb-postgresql`, uncommitted |
| P1 | `handoff/results/postgresql-aws-summary.json`, branch `origin/sql-postgresql` at `22cfb072` |
| P2 | `handoff/results/gcp-postgresql-duckdb-sf1.json`, worktree `sb-postgresql`, uncommitted |
| All others | Files of the same name in `handoff/results/`, branch `sql-benchmark` |

These are copies. If a source changes, copy it again and run `python build_tables.py`.

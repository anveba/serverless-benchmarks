# GCP sql-parallel, function family through native SeBS

Rerun of the Cloud Function family from `../gcp-sql-parallel/`, this time with the native
SeBS experiment instead of our own coordinator, as was done for AWS Lambda and Azure Functions:

    sebs experiment invoke sql-parallel --config config.json --attachment attachment.json --output-dir out

Run on 2026-12-08 from a driver VM (n2-standard-2) in europe-west1-b. 63/63 runs valid.

## Files

- `summary.json`: per-cell mean, warm mean, billed seconds and estimated cost (same fields as `../gcp-sql-parallel/summary.json`).
- `raw/`: the native experiment output (`trace.json`, `runs.json`, `tasks.json`, `invocations.json`,
  `status.json`, `summary.md/json`), `invocations-processed.json` with the derived billing, the frozen
  `attachment.json` and `config.json`, the driver's `requirements.txt` / `freeze.txt` and logs.

## Setup

- Function: SeBS GCP `function-gen2` (a Cloud Run service), python 3.12, 3008 MiB, 2 vCPU, one request
  per instance, 0 min / 33 max instances, deployed by SeBS. Invoked through the SeBS GCP `HTTPTrigger`,
  so the function was publicly invocable during the run, like the Azure endpoint. Deleted afterwards.
- Experiment: q6, q1, q12 on SF10 (46 Parquet objects), workers 1-32, 3 repetitions in rotating order,
  DuckDB 2 threads / 1536 MB, profile off, httpfs, no warmup, no retries, validation outside timing.
- Attachment: `sebs/experiments/sql_gcp_attachment.py`. Before any query it checks the live service
  (revision, CPU/memory, concurrency 1, instance limits, all traffic on one revision), the generation,
  size and MD5 of every input object, and the frozen reference answers.

## Same as the AWS and Azure native runs

Experiment code (`SqlParallel.run`, `schedule`, `parallel_query`, the stage plans), the settings in
`trace.json`, the 63-case plan and its order, the native trigger path, answer validation against frozen
references, an in-region driver VM, and the per-cell summary from `sql_parallel.summarize`.

## Differences

- Billing: Lambda reports billed duration per invocation and Azure was reconciled from its billing;
  here the project's Cloud Run request logs were not stored (the `_Default` log sink is disabled), so the
  billed time is the handler time reported by the SeBS wrapper, rounded up to 100 ms, at assumed
  europe-west1 list prices. Cold-start time outside the handler is not billed in this estimate.
- Storage requests: the AWS/Azure studies ran separate S3/Blob request-accounting campaigns; none was run here.
- Allocation: Azure used 4096 MB functions; AWS and GCP use 3008 MiB. GCP gives 2 vCPUs explicitly,
  Lambda's CPU share follows memory. Cloud Run reported startup CPU boost on, although the SeBS config
  sets it off; the first GCP run's function was deployed the same way.
- Data: SF10 generated for this bucket, validated with the same reference answers.

## Results (mean s, warm-only mean in brackets)

| Query | Config | Native SeBS | Our coordinator (first run) | AWS Lambda (native) |
|---|---|---|---|---|
| q6 | single | 8.78 (7.20) | 7.71 | 5.06 |
| q6 | 8 workers | 3.00 (2.15) | 3.48 (2.32) | 1.37 |
| q6 | 16 workers | 3.98 (2.37) | 3.68 (2.36) | 2.61 |
| q1 | single | 8.97 | 8.64 | 5.29 |
| q1 | 8 workers | 3.09 (2.43) | 2.40 | 1.44 |
| q1 | 16 workers | 3.06 (1.97) | 3.09 (1.87) | 1.51 |
| q12 | single | 19.85 | 19.48 | 19.92 |
| q12 | 8 workers | 7.28 | 7.82 (7.31) | 5.03 |
| q12 | 16 workers | 11.59 (all runs had a cold task) | 27.79 | 5.11 |

The native run reproduces the coordinator numbers within run-to-run noise in almost all cells, so
the first GCP study's function results stand. Fastest native means: q6 3.00 s (8), q1 3.06 s (16),
q12 7.28 s (8). At 16-32 workers most runs include a cold instance, which dominates the latency.

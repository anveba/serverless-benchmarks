# Cold vs warm starts: DuckDB function on Google Cloud

Status: 2026-11-29. Done, all resources deleted. Two runs, the second one supersedes the first.

## Question

How much slower is a request that lands on a fresh function instance (cold) than one on an
instance that already served a request (warm), and where does the extra time go?

## Setup

- Function: `710.sql-query`, Cloud Functions gen2, Python 3.12, 2048 MiB, 1 vCPU, one request
  per instance, europe-west1. Same function as the main GCP study.
- Data: TPC-H SF1 Parquet in Cloud Storage, read with DuckDB `httpfs`.
- Driver: n2-standard-2 VM in europe-west1-b, so no laptop or internet path in the timings.
- One query per request, every answer checked with the benchmark validator after timing.
  No retries, no warm-up.

Two ways to get a cold start:

1. **Forced.** Before each cold call the driver changes an environment variable, so GCP deploys
   a new revision, like SeBS `enforce_cold_start`. The next call is the first one on a new
   instance. It is followed by 2 warm calls on the same instance. 10 rounds x 5 queries, query
   order rotated each round.
2. **Idle.** Five separate copies of the function, one per query, that nothing else touches.
   Each is called once every 20 minutes (6 cycles), followed by 2 warm calls. This is the
   cold start a real user sees after the function scaled to zero.

The forced and idle loops ran at the same time on different functions, so redeploys never
touched the idle copies.

## Results (run 2, 240 calls, all valid)

Mean seconds. "Outside handler" is client latency minus handler time. "Import and other" is
handler time minus the three DuckDB timers; it includes the first `from function import
function`, which imports `duckdb`, because the GCP wrapper does that import inside the timed
part of the handler.

| | Calls | Client latency | Outside handler | Import and other | DuckDB connect | View setup | Query |
|---|---:|---:|---:|---:|---:|---:|---:|
| Forced cold | 50 | 5.75 | 0.04 | 2.81 | 0.97 | 0.17 | 1.76 |
| Idle cold (after 20 min) | 30 | 5.33 | 0.90 | 2.07 | 0.53 | 0.15 | 1.67 |
| Warm after forced | 100 | 2.21 | 0.02 | 0.06 | 0.14 | 0.12 | 1.88 |
| Warm after idle | 60 | 1.92 | 0.02 | 0.05 | 0.13 | 0.11 | 1.60 |

Medians: forced cold 5.60 s, idle cold 5.36 s, warm 1.81 s / 1.64 s.

Per query, mean client latency (s):

| | Q6 | Q1 | Q12 | Q3 | Q21 |
|---|---:|---:|---:|---:|---:|
| Forced cold | 5.07 | 4.90 | 5.99 | 5.73 | 7.06 |
| Idle cold | 4.97 | 4.45 | 4.95 | 5.74 | 6.52 |
| Warm | 1.20 | 1.21 | 1.89 | 2.03 | 4.19 |
| MB read per query | 49 | 54 | 59 | 69 | 113 |

## What it shows

- A cold start adds about 3.5 s, roughly the same for every query, so it hurts short queries
  most (Q6 is about 4x slower cold, Q21 about 1.7x).
- The largest part is loading the function code, mainly `import duckdb`: 2-2.8 s.
- Opening the first DuckDB connection is slower cold (about 0.5-1 s against 0.13 s), mostly
  loading the `httpfs` extension.
- The query itself takes the same time cold and warm. Every request opens a new in-memory
  database and the file cache is off, so a warm instance has no data cached anyway.
- Only the idle cold start pays about 0.9 s before the handler starts (instance start). The
  forced method hides this because Cloud Run starts an instance while it deploys the revision,
  but forced cold starts pay more import time, so both end up around 5.5 s.
- Every idle call was cold: after 20 minutes without traffic GCP had always scaled to zero.
- Idle cold latency dropped over the night (6.7 s in the first cycle, 4.2 s in the last); we
  did not investigate why.

The colleague's AWS Lambda run (us-east-1, all five queries in one call, see
[AWS_HANDOFF.md](AWS_HANDOFF.md)) also found about +3.4 s, mostly in handler execution, with the
cause not isolated. The GCP breakdown suggests it is the same: importing DuckDB and loading the
extension on the first request.

## Run 1 (2026-11-28)

Forced cold starts only, 150 calls, all valid: cold 5.93 s, warm 2.33 s. DuckDB timers were not
recorded because of a bug in the result path, fixed before run 2. Kept in
[gcp-function-cold-warm-sf1.json](results/gcp-function-cold-warm-sf1.json).

## Files

- Code: [evaluation/sql/gcp_coldwarm.py](../evaluation/sql/gcp_coldwarm.py) (runs on the driver),
  `gcp-coldwarm` task in [evaluation/sql/gcp_driver.py](../evaluation/sql/gcp_driver.py), tests in
  [evaluation/sql/test_gcp_coldwarm.py](../evaluation/sql/test_gcp_coldwarm.py).
- Summary: [gcp-function-cold-warm-idle-sf1.json](results/gcp-function-cold-warm-idle-sf1.json).
- Raw samples (local only, not committed): `results/gcp-coldwarm-2/driver/runs/full-1/`.
- Study scripts (local only): `results/gcp-coldwarm-2/` (`deploy.sh`, `launch.py` creates the five
  idle copies and the driver, `watch.py` collects and deletes everything).

## Reproducing

1. Deploy `710.sql-query` on GCP at SF1 with SeBS (`deploy.sh`, as in the main GCP study).
2. `launch.py` makes the function private, creates the five idle copies from the same source,
   writes `plan.json` and starts the driver with `submit(..., repetitions=10)`.
3. The driver runs `python -m evaluation.sql.gcp_coldwarm --plan ... --trace ... --rounds 10`
   (defaults: `--idle-gap 1200 --idle-cycles 6`). The idle part sets the run length, about 2 h.
4. `watch.py` downloads the samples and deletes the six functions and the driver.

## Limits

- One region, one memory size, SF1 only.
- 50 forced and 30 idle cold samples; idle cycles are 20 minutes apart and not independent of
  time of day.
- The function is the one-request-per-instance, 1 vCPU configuration; more CPU would likely
  shorten the import.

## Possible next steps

- The same forced and idle design on AWS Lambda in eu-north-1.
- Repeat at a larger memory / vCPU setting to see how much of the import time is CPU-bound.
- Vary the idle gap (5, 10, 20 min) to find when GCP scales to zero.

# Distributed SQL on Google Cloud, SF10 (2026-12-08)

Repeat of the AWS/Azure `sql-parallel` study (Q6, Q1, Q12 with fixed stage plans) in
europe-west1-b, study id `321b04`. All 216 runs returned correct answers.

- `summary.json`: setup, per-cell mean / warm mean / estimated cost.
- `full.log`: every run's time and validity, in the order it ran.
- `raw/<step>/`: `runs.json` (answers, times, stage timings), `tasks.json` (every function or
  worker call), `status.json`.

| Step | Setup | Runs |
|---|---|---:|
| functions | Cloud Functions gen2, 3008 MiB, 2 vCPU; whole query and 1/2/4/8/16/32 workers | 63 |
| cluster | n2-standard-2 workers (3008 MiB cap, DuckDB 2 threads / 1536 MB); 1 VM and 1-32 VMs | 63 |
| vm16 | n2-standard-16; small 3008/1536 with 2 threads, aggregate 24064/12288 with 2-16 threads | 45 |
| vm32 | n2-standard-32; aggregate 24064/12288 with 2-32 threads | 45 |

Fastest mean per family (s):

| Query | Functions | VM cluster | 16-vCPU VM | 32-vCPU VM | One function |
|---|---:|---:|---:|---:|---:|
| Q6 | 3.48 (8) | 1.38 (16) | 0.99 | 0.70 | 7.71 |
| Q1 | 2.40 (8) | 1.42 (16) | 0.73 | 0.73 | 8.64 |
| Q12 | 7.82 (8) | 4.97 (8) | 1.80 | 1.17 | 19.48 |

Differences from AWS/Azure: the function has 2 vCPUs (Lambda 3008 MB is about 1.7 vCPU, Azure
used 4096 MB); VMs have no external IP; disks are 10 GB pd-balanced. Costs use assumed list
prices, VM cost is busy-time allocation as in the AWS report, storage requests are not counted.
Function runs include cold starts (each new instance starts cold); `warm_mean_s` excludes runs
with a cold task.

Code: `evaluation/sql/gcp_parallel*.py`, study script `results/gcp-parallel/study.py` (local).

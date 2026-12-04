# SQL on serverless: experiment results

**Start here.** This folder has every recorded experiment of the DPHPC SQL benchmark project (status
22 November 2026) and is enough to build the presentation. You don't need the rest of the repository.

| Path | What it is |
|---|---|
| `README.md` | Question, setup, headline results, caveats, suggested slides |
| `EXPERIMENTS.md` | Every experiment: status, who ran it, configuration, secondary results, exclusions |
| `tables/*.csv` | Numbers to plot |
| `data/final/` | The five studies the conclusions rest on |
| `data/supporting/` | Smaller experiments. Show only with their caveat |
| `data/repeat/` | An earlier in-region run, for repeatability only |
| `data/superseded/` | Replaced runs. **Do not present as results** |
| `data/local/` | Laptop container runs. Memory limits only, **not cloud performance** |
| `build_tables.py` | Rebuilds `tables/` from `data/`: `python build_tables.py` |

## Project

We add an SQL analytics benchmark to [SeBS](https://github.com/spcl/serverless-benchmarks), a
cross-provider serverless benchmark suite, and ask:

1. How does DuckDB inside a function compare with DuckDB on an always-on VM, in latency and cost?
2. How do both compare with the provider's managed serverless SQL (Athena, Synapse, BigQuery)?
3. Separately, what does a function add in front of an external PostgreSQL database?

Two benchmarks: `710.sql-query` (DuckDB computes inside the function over Parquet in object storage)
and `720.sql-postgresql` (the function sends the query to a self-hosted PostgreSQL). They are
different architectures, so keep them on separate slides.

## Method (four main studies)

- **Data:** TPC-H SF1 as 20 Parquet objects (275 MB). Selected queries, not an official TPC-H result.
- **Queries:** one complete query per request, repeating Q6, Q1, Q12, Q3, Q21.

| Query | Character |
|---|---|
| Q6 | Selective scan and aggregate, one table |
| Q1 | Large scan with grouped aggregation, one table |
| Q12 | Two-table join with aggregation |
| Q3 | Three-table join, top 10 |
| Q21 | Four-table join with EXISTS and NOT EXISTS, the heaviest |

| Workload | Arrivals | Runs | Requests per system |
|---|---|---:|---:|
| Moderate | 100 requests, one every 2 s | 3 | 300 |
| Burst | 100 requests at once | 3 | 300 |
| Sparse | 100 requests, one every 30 s | 2 | 200 |

- **Driver:** a VM in the same region, at most 2 requests in flight, rotated system order.
- **Latency:** arrival to complete result, including waiting in the driver. p95 is nearest rank.
- **No warm-up, no retries, no result reuse.** A new DuckDB connection per query, file cache off.
- **Validation:** every answer is checked after timing. All requests in the final studies are valid.

## What was compared

| Study | System | Resources |
|---|---|---|
| AWS us-east-1, 3 Nov | EC2 VM | m7i-flex.large, 2 vCPU, 8 GB; 2 threads, 1536 MB per query |
| | Lambda | 2048 MB, CPU proportional to memory; 2 threads |
| AWS eu-north-1, 22 Nov | Lambda | Same configuration as us-east-1 |
| | Athena | Engine version 3, Glue tables over the same Parquet |
| Azure Sweden Central, 11 Nov | VM | Standard_D2s_v5, 2 vCPU, 8 GB; 2 threads, 1536 MB per query |
| | Functions | Classic Linux Consumption; **4 threads detected** |
| | Synapse | Serverless SQL, views over the same Parquet |
| Google Cloud europe-west1, 22 Nov | VM | n2-standard-2, 2 vCPU, 8 GB; 2 threads, 1536 MB per query |
| | Function | Gen2 (Cloud Run), 2048 MB, **1 vCPU**; 2 threads |
| | BigQuery | On-demand, external tables over the same Parquet |

AWS is two studies because EC2 and Athena ran in different regions and accounts. **Compare EC2 and
Athena each with the Lambda of its own study, never with each other.**

## Headline results

### Latency: mean / p95, seconds

| Study | System | Moderate | Burst | Sparse |
|---|---|---:|---:|---:|
| AWS us-east-1 | EC2 VM (DuckDB) | 1.308 / 2.603 | 33.700 / 63.669 | 1.352 / 2.710 |
|  | Lambda (DuckDB) | 1.626 / 2.978 | 40.219 / 76.103 | 1.679 / 3.148 |
| AWS eu-north-1 | Lambda (DuckDB) | 1.479 / 2.701 | 36.884 / 70.053 | 1.434 / 2.694 |
|  | Athena | 2.116 / 3.169 | 51.503 / 96.379 | 2.127 / 3.172 |
| Azure | Azure VM (DuckDB) | 0.585 / 0.965 | 20.543 / 38.721 | 0.636 / 1.101 |
|  | Azure Functions (DuckDB) | 0.843 / 1.493 | 21.084 / 40.002 | 0.916 / 1.592 |
|  | Synapse serverless SQL | 1.466 / 2.458 | 35.407 / 67.134 | 1.586 / 2.741 |
| Google Cloud | GCE VM (DuckDB) | 1.524 / 2.902 | 41.750 / 78.550 | 1.693 / 3.224 |
|  | Cloud Run function (DuckDB) | 2.671 / 4.846 | 65.677 / 125.080 | 2.730 / 4.863 |
|  | BigQuery on-demand | 0.730 / 1.012 | 17.972 / 33.207 | 0.897 / 1.204 |

Burst latency is mostly waiting for one of the two client slots. Time after dispatch is in the
`service_mean_s` column of `tables/main_comparison.csv`.

### Cost: USD per 100 queries, compute or scan only

| Study | System | Moderate | Burst | Sparse |
|---|---|---:|---:|---:|
| AWS us-east-1 | EC2 VM (DuckDB) | 0.00534 | 0.00180 | 0.07907 |
|  | Lambda (DuckDB) | 0.00536 | 0.00527 | 0.00553 |
| AWS eu-north-1 | Lambda (DuckDB) | 0.00488 | 0.00485 | 0.00472 |
|  | Athena | 0.03023 | 0.03023 | 0.03023 |
| Azure | Azure VM (DuckDB) | 0.00564 | 0.00115 | 0.08418 |
|  | Azure Functions (DuckDB) | 0.00087 (avg) | 0.00087 (avg) | 0.00087 (avg) |
|  | Synapse serverless SQL | 0.05777 | 0.05846 | 0.05821 |
| Google Cloud | GCE VM (DuckDB) | 0.00597 | 0.00248 | 0.08837 |
|  | Cloud Run function (DuckDB) | 0.00777 | 0.00772 | 0.00797 |
|  | BigQuery on-demand | 0.21458 | 0.21458 | 0.21458 |

Storage requests are extra where DuckDB reads object storage: about $0.0094 per 100 on AWS (measured
request counts, eu-north-1) and $0.0105 on Google Cloud (function measured, VM assumed equal). They
were not measured for AWS us-east-1 or Azure. With them:

| Comparison | Compute or scan only | With DuckDB's storage requests |
|---|---:|---:|
| Athena vs Lambda, moderate | 6.2x the cost | 2.1x |
| BigQuery vs function, moderate | 28x the cost | 12x |
| Google VM vs function, sparse | 11x the cost | 5.3x |

## Findings

1. **The always-on VM is faster than the function on every cloud and workload.** Mean latency at
   moderate load is 20% lower on AWS, 31% on Azure and 43% on Google Cloud. Azure's burst lead is
   only 3%.
2. **With sparse traffic the function is much cheaper.** On compute it is 14x cheaper than the VM
   on AWS, 97x on Azure and 11x on Google Cloud.
3. **The break-even depends on the cloud** (derived, not measured, compute only). A steadily busy VM
   becomes cheaper above about 1,800 queries/h on AWS and 1,400 on Google Cloud. On Azure it would
   need about 11,800, more than the roughly 9,000 this VM served with two slots, so it never does in
   this setup.
4. **Managed SQL is not uniformly better or worse.** Athena (40-48% higher mean) and Synapse (68-74%
   higher) are slower and more expensive than their functions. BigQuery is 3.0-3.7x faster than its
   function but about 12x the cost, including the function's storage requests. It bills about 360 MB
   per query where DuckDB reads roughly 50-113 MB of the same files.
5. **The query matters.** Q21 is the slowest for DuckDB everywhere. At moderate load Athena ties
   Lambda on Q21 (2.62 vs 2.64 s) but takes about twice as long on Q6 and Q1.
6. **A function in front of PostgreSQL adds almost no latency but does add cost.** On AWS at moderate
   load, 2.734 s through Lambda vs 2.706 s direct, and $0.0087 vs $0.0066 per 100. Raising the client
   limit from 2 to 8 did not finish a burst faster and used 4x the Lambda GB-seconds. The database
   must stay provisioned, so the function cannot remove its idle cost.

## Rules for presenting

- **Do not rank the clouds.** Regions, dates, CPUs, thread counts, runtimes and cost scopes differ.
  Compare systems within a study. A cross-cloud chart needs this caveat on the slide.
- **Burst is not a scalability test:** two requests in flight at most.
- **Do not explain Google's slower function by 1 vCPU alone.** Its 2 vCPU VM is also slower than the
  EC2 and Azure VMs. The cause was not isolated.
- **Azure Functions cost is one average** over all 800 requests, not measured per workload.
- **VM cost covers measured windows only.** Disk, IP, driver, setup and time between runs are excluded.
- **Price quality differs.** Azure: captured from the retail price API, 11 Nov. AWS eu-north-1:
  checked against the AWS price list, 22 Nov. AWS us-east-1 DuckDB study: recorded assumptions.
  AWS PostgreSQL: saved public price list. Google: only partly verified, with the VM rate ($0.107/h)
  from a third-party listing and the storage rate from a us-east1 example.
- **PostgreSQL vs DuckDB on Google Cloud was driven from a laptop** and has not been rerun. Label it.
  The AWS PostgreSQL study does not compare engines.
- **Samples are descriptive:** 2-3 runs, consecutive requests share environments. No confidence
  intervals or significance claims.

## Suggested slides

| # | Slide | Data | Form |
|---:|---|---|---|
| 1 | Question and the three architectures | Project | Diagram |
| 2 | Method: queries, workloads, driver | Method | Two small tables |
| 3 | Setups per cloud | What was compared | Table |
| 4 | Latency per cloud, moderate and sparse | `tables/main_comparison.csv` | Grouped bars, one panel per study |
| 5 | Burst, split into waiting and service | `queue_mean_s`, `service_mean_s` in the same file | Stacked bars |
| 6 | Cost per workload | `compute_or_scan_usd_per_100` in the same file | Grouped bars, log scale |
| 7 | When does always-on pay off? (main plot) | `tables/cost_vs_rate.csv`, `tables/cost_break_even.csv` | Line chart, log x and y, marked "derived" |
| 8 | Managed SQL vs DuckDB in a function | `tables/ratios_vs_function.csv` | Latency ratio against cost ratio |
| 9 | Differences per query | `tables/per_query.csv`, moderate | Small multiples |
| 10 | Function to external PostgreSQL | `tables/postgresql_aws.csv`, `tables/postgresql_aws_cold_warm_connections.csv` | Bars |
| 11 | Limitations | Rules for presenting | Bullets |
| 12 | Conclusions and future work | Findings, Not done | Bullets |

Backup slides: Lambda memory and cold starts, Google scale-out, local memory limits, PostgreSQL vs
DuckDB on Google Cloud. All are in `EXPERIMENTS.md`.

## Not done

Do not imply any of these were measured:

- Higher concurrency for the main studies
- SF10 or larger for the cross-provider studies
- EC2 and Athena in one region
- A 2 vCPU Google function
- Controlled cold/warm runs on Azure or Google Cloud
- Sparse PostgreSQL traffic, and PostgreSQL on Azure
- An in-region PostgreSQL vs DuckDB comparison
- Splitting one query across cloud functions (only a local prototype exists)
- Reconciliation with real invoices

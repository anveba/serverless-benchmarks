# PostgreSQL SQL benchmark on Google Cloud

`720.sql-postgresql` with self-hosted PostgreSQL on GCP, mirroring the AWS setup in
[sql-postgresql-aws.md](sql-postgresql-aws.md). Status: validated on GCP in europe-west1 (SF0.01 check, then the SF1 comparison below).

## Architecture

| AWS | GCP |
|---|---|
| EC2 with Docker PostgreSQL | Compute Engine VM (`e2-standard-2`) with the same pinned image |
| Lambda in the VPC, security group | Gen2 function with Direct VPC egress; a firewall rule admits only its network tag on 5432 |
| Secrets Manager and a private endpoint | Secret Manager; only the function service account can read the read-only login |
| SSM Run Command | An agent on the VM runs scripts from the staging bucket, requested through instance metadata |
| S3 staging bucket | Cloud Storage staging bucket |

The VM has an external address for outbound traffic only. Project SSH keys are blocked, and
PostgreSQL accepts only TLS with the read-only login from the functions. The function never
receives the superuser login.

Functions must be `function-gen2` in the same region as the storage, and the config sets one
request per instance (`gcp-concurrency: 1`), as on Lambda.

## Prerequisites

In the project, enable the Compute Engine API and the Secret Manager API, in addition to the APIs
of the [GCP setup](sql-gcp-setup.md). Give the SeBS service account these roles:

- Compute Admin: VM, firewall rule
- Secret Manager Admin: the secret and its permissions
- Service Account Admin: the VM and function service accounts
- Service Account User and Storage Admin, as for ordinary SeBS deployments

```bash
export GOOGLE_APPLICATION_CREDENTIALS=~/.sebs-gcp.json
cp configs/storage-postgresql-gcp.example.json configs/storage-postgresql-gcp.json
cp configs/sql-postgresql-gcp.example.json configs/sql-postgresql-gcp.json
```

Set the project in both, and keep the storage `region`/`zone` and the deployment `region` equal.

## Start, invoke, workload

```bash
sebs storage start sql configs/storage-postgresql-gcp.json \
  --output-json results/postgresql-gcp-storage.json
sebs storage status sql results/postgresql-gcp-storage.json

sebs benchmark invoke 720.sql-postgresql test \
  --config configs/sql-postgresql-gcp.json --deployment gcp \
  --trigger http --repetitions 1 --validate \
  --storage-configuration results/postgresql-gcp-storage.json \
  --cache cache-postgresql-gcp --output-dir results/postgresql-gcp-smoke

sebs experiment invoke sql-workload \
  --config configs/sql-postgresql-gcp.json --deployment gcp \
  --storage-configuration results/postgresql-gcp-storage.json \
  --cache cache-postgresql-gcp --output-dir results/postgresql-gcp-workload
```

`start` creates the resources and waits for the VM to report that PostgreSQL is ready, which takes a
few minutes the first time. Rerun it with the same files if it times out. Commands on the VM are
checkpointed in the state directory and never resubmitted automatically.

## Cleanup

`storage stop sql` stops the VM; its disk, bucket and secret remain billable. SeBS has no resource
cleanup for GCP, so delete the function in the console (Cloud Run functions) first, then:

```bash
sebs storage remove sql results/postgresql-gcp-storage.json --delete-data --dry-run
sebs storage remove sql results/postgresql-gcp-storage.json --delete-data
```

Removal refuses while a function still uses the storage's service account, and deletes the VM,
disk, firewall rule, bucket, secret and both service accounts.

## Results: PostgreSQL vs DuckDB in the function, SF1

Moderate workload (100 requests every 2 s, at most 2 in flight), two runs per backend in the order
PostgreSQL, DuckDB, DuckDB, PostgreSQL, driven from a laptop. 400/400 valid, no failures. Results:
[gcp-postgresql-duckdb-sf1.json](../handoff/results/gcp-postgresql-duckdb-sf1.json).

| Query | PostgreSQL warm query (s) | DuckDB warm query (s) |
|---|---:|---:|
| Q6 | 2.47 | 1.35 |
| Q1 | 16.79 | 1.87 |
| Q12 | 5.16 | 1.91 |
| Q3 | 3.13 | 2.25 |
| Q21 | 4.09 | 4.37 |
| All | 6.31 | 2.37 |

PostgreSQL averaged 6.3 s per query against 2.4 s, so two requests in flight could not keep up
with one arrival every 2 s: its requests queued in the driver, giving 65.8 s mean end-to-end latency
against 3.0 s for DuckDB. The mean includes that queue; compare the per-query times above. Q1, a
full-table aggregation, is the slowest in row-oriented PostgreSQL with one parallel worker; Q21
is as fast as DuckDB, probably helped by the primary-key indexes (not verified with query plans).
Connecting took about 28 ms warm.
Cold requests also fetched the login from Secret Manager (about 140 ms).

Estimated cost per 100 queries: PostgreSQL $0.024 (function $0.016, VM and disk $0.0075 for the
327 s window), DuckDB $0.019 (function $0.0083, storage requests $0.0105). The PostgreSQL function
costs more because it is billed while waiting for the database. Extrapolated to one query every
30 s (not measured), the VM dominates: about $0.084 against $0.019 per 100 queries. The idle VM
costs about $2 per day.

Different engines and storage formats: row tables with primary keys only against columnar
Parquet. The function memory differs (512 MiB and 2048 MiB), both with 1 vCPU.

## Tests

```bash
python -B -m unittest tests.test_sql_postgresql_gcp
```

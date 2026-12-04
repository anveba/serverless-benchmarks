"""Rebuild tables/*.csv from data/. Standard library only: python build_tables.py"""
import csv
import json
import math
import statistics as st
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUERIES = ["q6", "q1", "q12", "q3", "q21"]
WORKLOADS = ["moderate", "burst", "sparse"]


def load(name):
    return json.loads((HERE / "data" / name).read_text())


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def rounded(value, digits=4):
    return "" if value is None else round(value, digits)


def write(name, header, rows):
    with open(HERE / "tables" / name, "w", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def check(label, found, published, tolerance=0.0011):
    if abs(found - published) > tolerance:
        raise SystemExit(f"{label}: computed {found}, published {published}")


def main_studies():
    """One entry per system and workload, from the per-request samples."""
    ec2 = load("final/aws-us-east-1-ec2-lambda.json")
    for workload in WORKLOADS:
        for backend, system, kind in (("ec2", "EC2 VM (DuckDB)", "always-on"),
                                      ("lambda", "Lambda (DuckDB)", "function")):
            published = ec2["workloads"][workload][backend]
            samples = [s for run in ec2["runs"] if (run["workload"], run["backend"]) == (workload, backend)
                       for s in run["samples"]]
            yield ("aws-us-east-1", "AWS", "us-east-1", "2026-11-03", system, kind, workload, samples,
                   published["mean_latency_s"], published["estimated_cost_per_100_requests_usd"], None,
                   "window" if backend == "ec2" else "billed usage")

    athena = load("final/aws-eu-north-1-lambda-athena.json")
    for workload in WORKLOADS:
        for backend, system, kind in (("lambda", "Lambda (DuckDB)", "function"),
                                      ("athena", "Athena", "managed SQL")):
            published = athena["summary"]["workloads"][workload][backend]
            cost = published["usd_per_100"]
            samples = [s for s in athena["samples"] if (s["workload"], s["backend"]) == (workload, backend)]
            yield ("aws-eu-north-1", "AWS", "eu-north-1", "2026-11-22", system, kind, workload, samples,
                   published["latency"]["all"]["mean_s"],
                   cost.get("compute_and_requests", cost.get("scanned_data")), cost.get("s3_requests"),
                   "billed usage" if backend == "lambda" else "scanned bytes")

    azure = load("final/azure-swedencentral-vm-functions-synapse.json")
    totals = azure["costs"]["totals"]
    for workload in WORKLOADS:
        for backend, system, kind in (("vm", "Azure VM (DuckDB)", "always-on"),
                                      ("functions", "Azure Functions (DuckDB)", "function"),
                                      ("synapse", "Synapse serverless SQL", "managed SQL")):
            runs = [r for r in azure["runs"] if (r["workload"], r["backend"]) == (workload, backend)]
            samples = [s for run in runs for s in run["samples"]]
            if backend == "vm":
                cost = sum(r["observation_seconds"] for r in runs) * 0.102 / 3600 / len(samples) * 100
                basis = "window"
            elif backend == "functions":
                cost, basis = totals[backend]["cost_per_100_queries_usd"], "average of all workloads"
            else:
                # per-workload values as published in the Azure handoff
                cost = {"moderate": 0.057767, "burst": 0.058457, "sparse": 0.058210}[workload]
                basis = "processed data, approximate"
            yield ("azure-swedencentral", "Azure", "swedencentral", "2026-11-11", system, kind, workload,
                   samples, azure["workloads"][workload][backend]["mean_latency_s"], cost, None, basis)

    gcp = load("final/gcp-europe-west1-vm-function-bigquery.json")
    for workload in WORKLOADS:
        for backend, system, kind in (("gcp-vm", "GCE VM (DuckDB)", "always-on"),
                                      ("gcp-function", "Cloud Run function (DuckDB)", "function"),
                                      ("bigquery", "BigQuery on-demand", "managed SQL")):
            published = gcp["summary"][workload][backend]
            compute = published["compute_or_scan_usd_per_100"]
            storage = None if backend == "bigquery" else published["cost_per_100_usd"] - compute
            samples = [s for s in gcp["samples"] if (s["workload"], s["backend"]) == (workload, backend)]
            basis = {"gcp-vm": "window; storage assumed equal to function",
                     "gcp-function": "estimated billed time", "bigquery": "billed bytes"}[backend]
            yield ("gcp-europe-west1", "Google Cloud", "europe-west1", "2026-11-22", system, kind, workload,
                   samples, published["mean_s"], compute, storage, basis)


def build_main():
    rows, per_query, index = [], [], {}
    for (study, cloud, region, date, system, kind, workload, samples, published,
         compute, storage, basis) in main_studies():
        latency = [s["total_latency_s"] for s in samples]
        mean = st.mean(latency)
        check(f"{study} {system} {workload}", mean, published)
        if len(samples) != {"moderate": 300, "burst": 300, "sparse": 200}[workload]:
            raise SystemExit(f"{study} {system} {workload}: {len(samples)} samples")
        valid = sum(s["valid"] is True for s in samples)
        service = st.mean(s["service_latency_s"] for s in samples)
        cold = (sum(s.get("cold_start") is True for s in samples) if kind == "function" else None)
        rows.append([study, cloud, region, date, system, kind, workload, len(samples), valid,
                     rounded(mean, 3), rounded(st.median(latency), 3), rounded(p95(latency), 3),
                     rounded(service, 3), rounded(st.mean(s["queue_delay_s"] for s in samples), 3),
                     "" if cold is None else cold, rounded(compute, 5), rounded(storage, 5),
                     rounded(None if storage is None else compute + storage, 5), basis])
        index[study, kind, workload] = dict(mean=mean, compute=compute, service=service)
        for query in QUERIES:
            chosen = [s for s in samples if s["query"] == query]
            per_query.append([study, cloud, system, kind, workload, query, len(chosen),
                              rounded(st.mean(s["service_latency_s"] for s in chosen), 3),
                              rounded(p95([s["service_latency_s"] for s in chosen]), 3)])
    write("main_comparison.csv",
          ["study", "cloud", "region", "date", "system", "kind", "workload", "requests", "valid",
           "mean_s", "median_s", "p95_s", "service_mean_s", "queue_mean_s", "cold_starts",
           "compute_or_scan_usd_per_100", "storage_requests_usd_per_100", "total_with_storage_usd_per_100",
           "cost_basis"], rows)
    write("per_query.csv", ["study", "cloud", "system", "kind", "workload", "query", "requests",
                            "service_mean_s", "service_p95_s"], per_query)

    ratios = []
    for study in dict.fromkeys(row[0] for row in rows):
        for workload in WORKLOADS:
            function = index[study, "function", workload]
            for kind in ("always-on", "managed SQL"):
                other = index.get((study, kind, workload))
                if other:
                    ratios.append([study, workload, kind, rounded(other["mean"] / function["mean"], 3),
                                   rounded((other["mean"] / function["mean"] - 1) * 100, 1),
                                   rounded(other["compute"] / function["compute"], 2)])
    write("ratios_vs_function.csv", ["study", "workload", "system_kind", "latency_ratio_to_function",
                                     "latency_change_percent", "compute_or_scan_cost_ratio_to_function"], ratios)
    return index


def build_rate(index):
    """Derived, not measured: compute cost against a steady query rate."""
    curve, summary = [], []
    for study, vm_hour in (("aws-us-east-1", 0.09576), ("azure-swedencentral", 0.102),
                           ("gcp-europe-west1", 0.107)):
        function = st.mean(index[study, "function", w]["compute"] for w in WORKLOADS) / 100
        # throughput of the two-slot burst
        capacity = 2 * 3600 / index[study, "always-on", "burst"]["service"]
        even = vm_hour / function
        summary.append([study, vm_hour, rounded(function, 8), round(even), round(capacity),
                        "yes" if even <= capacity else "no"])
        for rate in (30, 60, 120, 300, 600, 1000, 1200, 1500, 1800, 2500, 3600, 5000, 7500):
            if rate <= capacity:
                curve.append([study, rate, rounded(vm_hour / rate * 100, 5), rounded(function * 100, 5)])
    write("cost_break_even.csv", ["study", "vm_usd_per_hour", "function_compute_usd_per_query",
                                  "break_even_queries_per_hour", "vm_capacity_two_slots_queries_per_hour",
                                  "break_even_within_capacity"], summary)
    write("cost_vs_rate.csv", ["study", "queries_per_hour", "vm_usd_per_100", "function_usd_per_100"], curve)


def build_postgresql():
    data = load("final/aws-us-east-1-postgresql-summary.json")
    # costs as published in POSTGRESQL_HANDOFF.md
    costs = {("moderate", 2): (0.006562, 0.008710), ("burst", 2): (0.005247, 0.007855),
             ("burst", 8): (0.005336, 0.015995)}
    rows, queries = [], []
    for study in data["workloads"].values():
        workload = "moderate" if study["arrival_spacing_s"] else "burst"
        slots = study["max_in_flight"]
        if (workload, slots) not in costs:
            continue
        for i, (backend, system) in enumerate((("postgresql", "Driver to PostgreSQL"),
                                               ("lambda", "Lambda to PostgreSQL"))):
            values = study["backends"][backend]
            if values["requests"] != 300:
                raise SystemExit(f"PostgreSQL {workload} {slots}: {values['requests']} requests")
            rows.append([system, workload, slots, values["requests"], values["valid"],
                         rounded(values["mean_s"], 3), rounded(values["median_s"], 3), rounded(values["p95_s"], 3),
                         rounded(values["mean_queue_s"], 3), values.get("cold_starts", ""),
                         rounded(values.get("billed_gb_seconds"), 3), costs[workload, slots][i]])
            for query in QUERIES:
                part = values["per_query"][query]
                queries.append([system, workload, slots, query, rounded(part["mean_latency_s"], 3),
                                rounded(part["mean_sql_fetch_s"], 3)])
    if len(rows) != 6:
        raise SystemExit(f"PostgreSQL: expected 6 rows, found {len(rows)}")
    write("postgresql_aws.csv", ["system", "workload", "client_slots", "requests", "valid", "mean_s", "median_s",
                                 "p95_s", "queue_mean_s", "cold_starts", "lambda_gb_seconds", "usd_per_100"], rows)
    write("postgresql_aws_per_query.csv", ["system", "workload", "client_slots", "query",
                                           "mean_latency_s", "mean_sql_fetch_s"], queries)

    rows = []
    for query in QUERIES:
        cell = data["cold_warm"]["queries"][query]
        fresh, reuse = [data["baseline_fresh_reuse"][p][query] for p in ("fresh", "reuse")]
        rows.append([query] + [rounded(v, 3) for v in (
            cell["cold"]["aws_execution_s"], cell["warm"]["aws_execution_s"],
            fresh["mean_aws_execution_s"], reuse["mean_aws_execution_s"],
            cell["cold"]["credentials_ms"], cell["cold"]["connect_ms"])])
    write("postgresql_aws_cold_warm_connections.csv",
          ["query", "cold_execution_s", "warm_execution_s", "fresh_connection_execution_s",
           "reused_connection_execution_s", "cold_credentials_ms", "cold_connect_ms"], rows)

    data = load("supporting/gcp-postgresql-duckdb-sf1.json")
    rows = []
    for backend in ("postgresql", "duckdb"):
        for query in QUERIES + ["all"]:
            chosen = [s for s in data["samples"] if s["backend"] == backend and query in ("all", s["query"])]
            warm = st.mean(s["query_s"] for s in chosen if not s["cold_start"])
            check(f"GCP PostgreSQL {backend} {query}", warm, data["summary"][backend][query]["mean_warm_query_s"])
            rows.append([backend, query, len(chosen), rounded(warm, 3),
                         rounded(st.mean(s["total_latency_s"] for s in chosen), 3),
                         rounded(st.mean(s["queue_delay_s"] for s in chosen), 3)])
    write("postgresql_vs_duckdb_gcp_laptop.csv",
          ["engine", "query", "requests", "warm_query_mean_s", "end_to_end_mean_s", "queue_mean_s"], rows)


def build_supporting():
    groups = defaultdict(list)
    for s in load("supporting/aws-sf1-memory.json")["samples"]:
        groups[s["memory_mb"]].append(s)
    write("lambda_memory_sweep.csv", ["memory_mb", "samples", "five_query_execution_mean_s", "billed_gb_seconds_mean"],
          [[m, len(g), rounded(st.mean(s["execution_us"] for s in g) / 1e6, 3),
            rounded(st.mean(s["gb_seconds"] for s in g), 3)] for m, g in sorted(groups.items())])

    groups = defaultdict(list)
    for s in load("supporting/aws-cold-warm.json")["samples"]:
        groups[s["scale_factor"], s["mode"]].append(s)
    write("lambda_cold_warm.csv", ["scale_factor", "start", "samples", "five_query_execution_mean_s", "client_mean_s"],
          [[sf, mode, len(g), rounded(st.mean(s["execution_us"] for s in g) / 1e6, 3),
            rounded(st.mean(s["client_us"] for s in g) / 1e6, 3)] for (sf, mode), g in sorted(groups.items())])

    rows = []
    for name, run in load("supporting/gcp-burst-sf1.json")["runs"].items():
        s = run["summary"]
        rows.append([name.rsplit("_", 1)[-1], s["valid"], s["instances"], s["cold_starts"], s["mean_latency_s"],
                     s["p95_latency_s"], s["mean_service_s"], s["all_done_s"]])
    write("gcp_scale_out_laptop.csv", ["client_slots", "valid", "instances", "cold_starts", "mean_s", "p95_s",
                                       "service_mean_s", "all_done_s"], rows)

    rows = []
    for name in ("limits", "ceiling"):
        for line in (HERE / "data" / "local" / f"{name}.jsonl").read_text().splitlines():
            s = json.loads(line)
            rows.append([name, s["sf"], s["query"], s["memory"], s.get("mode", ""), s["ok"],
                         rounded(s.get("client_ms"), 1), s.get("peak_rss_mb") or ""])
    write("local_memory_limits.csv", ["experiment", "scale_factor", "query", "memory_mb", "read_mode", "ok",
                                      "client_ms", "peak_rss_mb"], rows)

    rows = []
    for line in (HERE / "data" / "local" / "parallel.jsonl").read_text().splitlines():
        s = json.loads(line)
        rows.append([s["scale_factor"], s["query"], s["workers"], s["partitions"], rounded(s["total_time_ms"], 1),
                     s["get_requests"], s["objects_written"]])
    write("local_parallel.csv", ["scale_factor", "query", "workers", "partitions", "total_ms", "get_requests",
                                 "objects_written"], rows)


if __name__ == "__main__":
    build_rate(build_main())
    build_postgresql()
    build_supporting()
    print("tables rebuilt, published means match")

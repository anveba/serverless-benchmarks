"""Replay the same trace against EC2, Lambda, Athena or BigQuery."""
import argparse
import json
import urllib.request
from pathlib import Path

import boto3

from evaluation.sql.athena_client import AthenaClient
from evaluation.sql.bigquery_client import BigQueryClient
from evaluation.sql.gcp_client import GCPFunctionClient
from evaluation.sql.lambda_client import LambdaClient
from evaluation.sql.replay_service import ServiceClient, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", required=True,
                        choices=["ec2", "lambda", "athena", "bigquery", "gcp-function", "gcp-vm",
                                 "gcp-pg-function", "gcp-pg-direct"])
    parser.add_argument("--plan", type=Path, default=Path("comparison/private-driver.json"))
    parser.add_argument("--trace", type=Path, default=Path("comparison/trace.json"))
    parser.add_argument("--athena-state", type=Path, default=Path("comparison/athena.json"))
    parser.add_argument("--bigquery-state", type=Path, default=Path("results/sql-bigquery/bigquery.json"))
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    trace = json.loads(args.trace.read_text())
    if args.backend in ("gcp-pg-function", "gcp-pg-direct"):
        from evaluation.sql.gcp_postgres import GCPDirectPostgresClient, GCPPostgresFunctionClient
        plan = json.loads(args.plan.read_text())
        if args.backend == "gcp-pg-function":
            client = GCPPostgresFunctionClient(plan["pg_function"], trace["input"])
        else:
            client = GCPDirectPostgresClient(plan["pg_secret"], trace["input"])
        raise SystemExit(0 if run(trace, client, args.output_dir) else 1)
    if args.backend == "gcp-function":
        plan = json.loads(args.plan.read_text())
        client = GCPFunctionClient(plan["function"], trace["input"])
        raise SystemExit(0 if run(trace, client, args.output_dir) else 1)
    if args.backend == "gcp-vm":
        plan = json.loads(args.plan.read_text())
        request = urllib.request.Request(
            "http://metadata.google.internal/computeMetadata/v1/instance/attributes/sebs-token",
            headers={"Metadata-Flavor": "Google"})
        with urllib.request.urlopen(request, timeout=10) as response:
            token = response.read().decode()
        client = ServiceClient(plan["server"]["endpoint"], token)
        raise SystemExit(0 if run(trace, client, args.output_dir) else 1)
    if args.backend in ("athena", "bigquery"):
        if args.backend == "athena":
            client = AthenaClient(json.loads(args.athena_state.read_text()))
        else:
            client = BigQueryClient(json.loads(args.bigquery_state.read_text()))
        raise SystemExit(0 if run(trace, client, args.output_dir) else 1)
    plan = json.loads(args.plan.read_text())
    if args.backend == "ec2":
        token = boto3.client("ssm", region_name=plan["region"]).get_parameter(
            Name=plan["token_parameter"], WithDecryption=True)["Parameter"]["Value"]
        client = ServiceClient(plan["server_endpoint"], token)
    else:
        client = LambdaClient(plan["lambda_function"], trace["input"], plan["region"])
    raise SystemExit(0 if run(trace, client, args.output_dir) else 1)


if __name__ == "__main__":
    main()

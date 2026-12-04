"""PostgreSQL direct vs through a function on GCP, the counterpart of the AWS paired study.

Both paths run the deployed 720.sql-postgresql handler against the same database: the
function path invokes the Cloud Function, the direct path runs the same handler and SQL
wrapper inside the driver VM, which reaches the database through the clients' firewall tag.
"""
import copy
import datetime
import importlib.util
import json
import os
from pathlib import Path
import re
import threading
import time
import uuid

from evaluation.sql.gcp_client import GCPFunctionClient
from sebs.faas.function import ExecutionResult

ROOT = Path(__file__).resolve().parents[2]
# the same three workloads as the AWS study, 3 runs of 100 each
WORKLOADS = {"moderate": 3, "burst": 3, "burst8": 3}
PACKAGE = "driver_function"
SOURCES = {
    f"{PACKAGE}/function.py": "benchmarks/700.analytics/720.sql-postgresql/python/function.py",
    f"{PACKAGE}/queries.py": "benchmarks/700.analytics/720.sql-postgresql/python/queries.py",
    f"{PACKAGE}/sql.py": "benchmarks/wrappers/common/python/sql.py",
}
FAILURE = re.compile(r"SQL request failed at (credentials|connect|dataset check|query) "
                     r"\(([A-Za-z][A-Za-z0-9_]*)\); no query was retried")


def package_files(root=ROOT):
    """The handler, queries and wrapper as one importable package for the direct path."""
    files = {f"{PACKAGE}/__init__.py": b""}
    files.update({name: (root / source).read_bytes() for name, source in SOURCES.items()})
    return files


def check_input(payload, trace):
    if trace["input"] != payload or payload.get("connection_policy") != "fresh":
        raise ValueError("Both paths must use the same prepared SF1 fresh-connection input")


class GCPPostgresFunctionClient(GCPFunctionClient):
    backend = "gcp-pg-function"

    def health(self):
        return {"provider": "gcp", "function": self.state["name"], "region": self.state["region"],
                "engine": "postgresql", "namespace": self.input["namespace"],
                "input_fingerprint": self.input["input_fingerprint"],
                "source": "recorded SeBS deployment; not a live control-plane query"}

    def verify(self, health, trace):
        check_input(self.input, trace)


class GCPDirectPostgresClient:
    backend = "gcp-pg-direct"
    cold_start_semantics = "not_applicable; persistent driver, one handler and credential cache per worker"

    def __init__(self, secret, payload, root=ROOT):
        self.input = copy.deepcopy(payload)
        self.root = Path(root)
        self.endpoint = "private-postgresql://" + payload["namespace"]
        # read by the wrapper, as SeBS sets it on the function
        os.environ["SEBS_SQL_CONFIG"] = json.dumps({"type": "postgresql", "gcp_secret": secret})
        self.local = threading.local()

    def health(self):
        return {"engine": "postgresql", "namespace": self.input["namespace"],
                "input_fingerprint": self.input["input_fingerprint"],
                "source": "deployed benchmark handler and SQL wrapper, run on the driver"}

    def verify(self, health, trace):
        check_input(self.input, trace)

    def handler(self):
        # each worker has its own wrapper and credential cache, like separate function
        # instances; a shared wrapper would serialize queries on its lock
        if not hasattr(self.local, "module"):
            from driver_function import sql
            spec = importlib.util.spec_from_file_location(
                f"{PACKAGE}.worker_{uuid.uuid4().hex}", self.root / PACKAGE / "function.py")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            module.client = sql.sql()
            self.local.module = module
        return self.local.module.handler

    def invoke(self, query):
        payload = copy.deepcopy(self.input)
        payload["queries"] = [query]
        begin = datetime.datetime.now()
        started = time.perf_counter_ns()
        failure = False
        try:
            # serialize as the function would, so both intervals include it
            body = json.loads(json.dumps(self.handler()(payload)))
        except RuntimeError as error:
            failure = True
            body = {"error": "Direct PostgreSQL execution failed; no query retried"}
            # keep only the stage and exception class, never a connection string
            detail = FAILURE.fullmatch(str(error))
            if detail:
                body.update(failure_stage=detail[1], cause_type=detail[2])
        result = ExecutionResult.from_times(begin, datetime.datetime.now())
        result.times.client = (time.perf_counter_ns() - started) // 1000
        result.stats.failure, result.stats.cold_start = failure, None
        result.request_id = str(uuid.uuid4())
        result.output = {**body, "query": query, "request_id": result.request_id}
        return result

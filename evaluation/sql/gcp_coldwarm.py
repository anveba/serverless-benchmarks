"""Controlled cold vs warm starts of the DuckDB function on GCP, run on the driver VM.

Each round forces a cold start the way SeBS does (a changed environment variable makes GCP
start a new revision), calls one query once, then twice more on the now warm instance.

    python -m evaluation.sql.gcp_coldwarm --plan PLAN --trace TRACE --output-dir DIR [--rounds 10]
"""
import argparse
import json
from pathlib import Path
import threading
import time
import uuid

import google.auth
from google.auth.transport.requests import AuthorizedSession

from evaluation.sql.gcp_client import GCPFunctionClient
from evaluation.sql.service import ROOT
from sebs.benchmark import load_benchmark_input

FUNCTIONS = "https://cloudfunctions.googleapis.com/v2"
ORDER = ["q6", "q1", "q12", "q3", "q21"]
WARM_CALLS = 2


class Redeployer:
    def __init__(self, state):
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        self.session = AuthorizedSession(credentials)
        project = state.get("project") or credentials.project_id
        self.name = f"projects/{project}/locations/{state['region']}/functions/{state['name']}"

    def request(self, method, url, **kwargs):
        response = self.session.request(method, url, timeout=120, **kwargs)
        if not response.ok:
            raise RuntimeError(f"GCP request failed ({response.status_code}) {method} {url.split('?')[0]}")
        return response.json()

    def force_cold(self):
        """New revision with a changed variable; returns the seconds it took to become ready."""
        begin = time.monotonic()
        function = self.request("GET", f"{FUNCTIONS}/{self.name}")
        envs = dict(function["serviceConfig"].get("environmentVariables", {}))
        envs["SEBS_COLD_START"] = uuid.uuid4().hex
        operation = self.request("PATCH", f"{FUNCTIONS}/{self.name}?updateMask=serviceConfig.environmentVariables",
                                 json={"serviceConfig": {"environmentVariables": envs}})
        while not operation.get("done"):
            time.sleep(3)
            operation = self.request("GET", f"{FUNCTIONS}/{operation['name']}")
        if "error" in operation:
            raise RuntimeError("Function update failed: " + json.dumps(operation["error"])[:300])
        return time.monotonic() - begin


def check(validator, trace, query, result):
    if result.stats.failure:
        return False, "function returned an error"
    try:
        error = validator.validate_output(
            None, {"scale_factor": trace["input"]["scale_factor"], "queries": [query]},
            {"result": result.output["result"]}, "python")
    except Exception as error:  # report, do not retry
        return False, f"{type(error).__name__}: {error}"
    return error is None, error


def sample(client, validator, trace, query, start, round_id, call):
    result = client.invoke(query)
    valid, error = check(validator, trace, query, result)
    # the 710 handler nests per-query timings under "queries"
    measurement = ((result.output.get("measurement") or {}).get("queries") or {}).get(query, {})

    def seconds(key):
        return measurement[key] / 1e6 if measurement.get(key) is not None else None

    return {"round": round_id, "call": call, "query": query, "start": start,
            "client_s": (result.times.client or 0) / 1e6 or None,
            "handler_s": (result.output.get("provider_metrics") or {}).get("handler_s"),
            # DuckDB: open and configure, create views over the files, run the query
            "connect_s": seconds("connect_time"), "setup_s": seconds("setup_time"), "query_s": seconds("query_time"),
            "bytes_read": measurement.get("bytes_read"),
            "is_cold": result.stats.cold_start, "valid": valid, "validation_error": error,
            "container_id": (result.output.get("execution_environment") or {}).get("container_id")}


def idle_study(functions, trace, validator, gap, cycles, output, log):
    """One function per query, called once every gap seconds and otherwise left alone."""
    clients = {query: GCPFunctionClient(state, trace["input"]) for query, state in functions.items()}
    samples = []
    # the copies were just deployed and may still have an instance; wait one gap first
    begin = time.monotonic()
    for cycle in range(1, cycles + 1):
        time.sleep(max(0, begin + cycle * gap - time.monotonic()))
        for query, client in clients.items():
            samples.append(sample(client, validator, trace, query, "idle", cycle, 0))
            for call in range(1, WARM_CALLS + 1):
                samples.append(sample(client, validator, trace, query, "warm-after-idle", cycle, call))
            log(f"idle cycle {cycle} {query}: first {samples[-3]['client_s']:.2f}s is_cold={samples[-3]['is_cold']}")
        output.write_text(json.dumps(samples, indent=2) + "\n")
    return samples


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--idle-gap", type=int, default=1200, help="seconds between idle calls")
    parser.add_argument("--idle-cycles", type=int, default=6)
    args = parser.parse_args()
    plan, trace = json.loads(args.plan.read_text()), json.loads(args.trace.read_text())
    state = {**plan["function"], "project": plan["project"]}
    client = GCPFunctionClient(state, trace["input"])
    redeployer = Redeployer(state)
    validator = load_benchmark_input(str(ROOT / "benchmarks/700.analytics/710.sql-query"))
    args.output_dir.mkdir(parents=True, exist_ok=False)
    idle = {}
    if plan.get("idle_functions"):
        # separate functions, so the forced redeploys never touch them
        thread = threading.Thread(target=lambda: idle.update(samples=idle_study(
            plan["idle_functions"], trace, validator, args.idle_gap, args.idle_cycles,
            args.output_dir / "idle-samples.json", lambda text: print(text, flush=True))), daemon=True)
        thread.start()
    samples = []
    for round_id in range(1, args.rounds + 1):
        # rotate the query order between rounds
        order = ORDER[(round_id - 1) % 5:] + ORDER[:(round_id - 1) % 5]
        for query in order:
            redeploy_s = redeployer.force_cold()
            record = sample(client, validator, trace, query, "cold", round_id, 0)
            record["redeploy_s"] = round(redeploy_s, 1)
            samples.append(record)
            for call in range(1, WARM_CALLS + 1):
                samples.append(sample(client, validator, trace, query, "warm", round_id, call))
            print(f"round {round_id} {query}: cold {record['client_s']:.2f}s is_cold={record['is_cold']} "
                  f"warm {samples[-1]['client_s']:.2f}s valid={all(s['valid'] for s in samples[-3:])}", flush=True)
            (args.output_dir / "samples.json").write_text(json.dumps(samples, indent=2) + "\n")
    if plan.get("idle_functions"):
        thread.join()
    meta = {"function": plan["function"]["name"], "rounds": args.rounds, "warm_calls_per_cold": WARM_CALLS,
            "method": "environment variable changed before each cold call, as SeBS enforce_cold_start",
            "idle": {"functions": {q: f["name"] for q, f in plan.get("idle_functions", {}).items()},
                     "gap_s": args.idle_gap, "cycles": args.idle_cycles},
            "input": trace["input"], "automatic_retries": False}
    (args.output_dir / "trace.json").write_text(json.dumps(meta, indent=2) + "\n")
    everything = samples + idle.get("samples", [])
    # an idle call that found a kept instance is a result, not a failure
    good = all(s["valid"] for s in everything) and all(s["is_cold"] is (s["start"] == "cold") for s in samples)
    raise SystemExit(0 if good else 1)


if __name__ == "__main__":
    main()

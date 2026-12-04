"""Run the SQL comparison from a driver VM in the functions' GCP region.

Like the AWS and Azure drivers, the measured requests leave from the cloud region rather
than from a laptop. The VM runs with the deployment service account attached, so no key file
is copied to it; jobs are sent through the same metadata-command agent as the PostgreSQL VM.

    python -m evaluation.sql.gcp_driver launch --plan PLAN --trace TRACE --bigquery-state STATE
    python -m evaluation.sql.gcp_driver submit --run-id RUN [--workload all] [--count 100]
    python -m evaluation.sql.gcp_driver status --run-id RUN
    python -m evaluation.sql.gcp_driver collect --run-id RUN
    python -m evaluation.sql.gcp_driver remove
"""
import argparse
import copy
import hashlib
import io
import json
from pathlib import Path
import tarfile
import time
from urllib.parse import quote
import uuid

import google.auth
from google.auth.transport.requests import AuthorizedSession

from evaluation.sql.gcp_postgres import WORKLOADS as PG_WORKLOADS, package_files
from evaluation.sql.gcp_service import scheduling
from sebs.storage.gcp_postgresql_bootstrap import AGENT, HELPER, UNIT

ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / "results" / "gcp-driver"
COMPUTE = "https://compute.googleapis.com/compute/v1"
STORAGE = "https://storage.googleapis.com/storage/v1"
UPLOAD = "https://storage.googleapis.com/upload/storage/v1"
IMAGE = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
WORKLOADS = {"moderate": 3, "burst": 3, "sparse": 2}

STARTUP = f"""#!/bin/bash
set -euo pipefail
export HOME=/root
umask 022
# the agent and its helper are shared with the PostgreSQL VM, which installs them here
mkdir -p /opt/sebs-postgres /opt/sebs-driver
exec >>/opt/sebs-driver/bootstrap.log 2>&1
if test -f /opt/sebs-driver/ready; then exit 0; fi
cat > /opt/sebs-postgres/gcs.py <<'SEBS_HELPER'
{HELPER}
SEBS_HELPER
# on failure, publish the log: the VM has no SSH access
trap 'python3 /opt/sebs-postgres/gcs.py upload status/bootstrap.log /opt/sebs-driver/bootstrap.log || true; python3 /opt/sebs-postgres/gcs.py status failed || true' ERR
apt-get update
apt-get install -y python3-venv python3-dev build-essential libcurl4-openssl-dev libssl-dev
python3 -m venv /opt/sebs-driver/venv
python3 - <<'SEBS_BUNDLE'
import hashlib, sys, tarfile
sys.path.insert(0, "/opt/sebs-postgres")
import gcs
archive = "/opt/sebs-driver/code.tar.gz"
gcs.download(gcs.attribute("sebs-bucket"), gcs.attribute("sebs-bundle"), archive)
if hashlib.sha256(open(archive, "rb").read()).hexdigest() != gcs.attribute("sebs-bundle-sha256"):
    raise RuntimeError("Driver bundle checksum mismatch")
with tarfile.open(archive) as bundle:
    bundle.extractall("/opt/sebs-driver/repo", filter="data")
SEBS_BUNDLE
# the sql extra adds the PostgreSQL client for the direct path
/opt/sebs-driver/venv/bin/pip install -e "/opt/sebs-driver/repo[sql]"
cd /opt/sebs-driver/repo && /opt/sebs-driver/venv/bin/python -c "import evaluation.sql.cloud_replay"
cat > /opt/sebs-postgres/agent.py <<'SEBS_AGENT'
{AGENT}
SEBS_AGENT
cat > /etc/systemd/system/sebs-agent.service <<'SEBS_UNIT'
{UNIT}
SEBS_UNIT
systemctl daemon-reload
systemctl enable --now sebs-agent
touch /opt/sebs-driver/ready
python3 /opt/sebs-postgres/gcs.py status ready
"""


def workload_trace(source, workload, count):
    """The same schedules as the AWS and Azure studies (see evaluation/sql/azure_run.py)."""
    # burst8 is the AWS PostgreSQL study's burst with eight requests in flight
    intervals = {"moderate": 2, "burst": 0, "sparse": 30, "burst8": 0}
    trace = copy.deepcopy(source)
    order = ["q6", "q1", "q12", "q3", "q21"]
    requests = [{"at": i * intervals[workload], "query": order[i % 5]} for i in range(count)]
    trace["requests"] = requests
    trace.setdefault("settings", {}).update(requests=copy.deepcopy(requests),
                                            **{"max-in-flight": 8 if workload == "burst8" else 2})
    trace.update(validation_in_timing=False, warmup=False, automatic_retries=False)
    return trace


def make_tasks(workload, count, repetitions=None, backends=("gcp-function", "bigquery"), workloads=None):
    """Same order rotation as the AWS and Azure runners."""
    workloads = workloads or WORKLOADS
    backends = list(backends)
    tasks = []
    for name in (list(workloads) if workload == "all" else [workload]):
        for repetition in range(1, (repetitions or workloads[name]) + 1):
            offset = (repetition - 1) % len(backends)
            for backend in backends[offset:] + backends[:offset]:
                tasks.append({"id": f"{name}/repeat-{repetition}/{backend}", "backend": backend,
                              "workload": name, "count": count})
    return tasks


def job_script(run_id, tasks, bucket, delete=()):
    # the agent runs without HOME; DuckDB in the validator needs one
    lines = ["set -u", "export HOME=/root", "cd /opt/sebs-driver/repo", "PY=/opt/sebs-driver/venv/bin/python",
             f"OUT=/opt/sebs-driver/runs/{run_id}", "mkdir -p $OUT"]
    for task in tasks:
        name = task["id"].replace("/", "_")
        if task["backend"] == "gcp-coldwarm":
            command = (f"$PY -m evaluation.sql.gcp_coldwarm --plan comparison/private-driver.json "
                       f"--trace comparison/traces/moderate-10.json --rounds {task['count']}")
        else:
            command = (f"$PY -m evaluation.sql.cloud_replay --backend {task['backend']} "
                       f"--trace comparison/traces/{task['workload']}-{task['count']}.json "
                       f"--plan comparison/private-driver.json --bigquery-state comparison/bigquery.json")
        lines += [
            f"echo \"$(date +%H:%M:%S) {task['id']}\"",
            f"{command} --output-dir $OUT/{task['id']} || echo \"FAILED {task['id']}\"",
            # upload after each run, so finished runs survive a later failure
            f"tar -czf /tmp/{name}.tar.gz -C $OUT {task['id']} && python3 -c \"import sys; "
            f"sys.path.insert(0, '/opt/sebs-postgres'); import gcs; "
            f"gcs.upload('{bucket}', 'results/{run_id}/{name}.tar.gz', open('/tmp/{name}.tar.gz', 'rb').read())\"",
        ]
    if delete:
        # the result file of a job that deletes its own VM is never written, so mark the end first
        lines.append(f"echo finished > /tmp/finished && python3 /opt/sebs-postgres/gcs.py upload "
                     f"status/finished-{run_id} /tmp/finished")
        for url in delete:
            lines.append(f"python3 -c \"import sys; sys.path.insert(0, '/opt/sebs-postgres'); import gcs; "
                         f"gcs.request('DELETE', '{url}').close()\" || echo \"FAILED delete\"")
    return "\n".join(lines) + "\n"


class Driver:
    def __init__(self, folder=STATE):
        self.folder = Path(folder)
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        self.session = AuthorizedSession(credentials)
        self.state = json.loads((self.folder / "driver.json").read_text()) \
            if (self.folder / "driver.json").exists() else None

    def request(self, method, url, allowed=(), **kwargs):
        response = self.session.request(method, url, timeout=600, **kwargs)
        if response.status_code in allowed:
            return None
        if not response.ok:
            raise RuntimeError(f"GCP request failed ({response.status_code}) {method} "
                               f"{url.split('?')[0]}: {response.text[:400]}")
        return response.json() if response.content else {}

    def wait(self, operation):
        while operation and operation.get("status") != "DONE":
            time.sleep(2)
            operation = self.request("GET", operation["selfLink"])
        if operation and "error" in operation:
            raise RuntimeError("GCP operation failed: " + json.dumps(operation["error"])[:400])

    def upload(self, name, data):
        self.request("POST", f"{UPLOAD}/b/{self.state['bucket']}/o?uploadType=media&name={quote(name, safe='')}",
                     data=data, headers={"Content-Type": "application/octet-stream"})

    def exists(self, name):
        return self.request("GET", f"{STORAGE}/b/{self.state['bucket']}/o/{quote(name, safe='')}",
                            allowed=(404,)) is not None

    def download(self, name):
        response = self.session.get(f"{STORAGE}/b/{self.state['bucket']}/o/{quote(name, safe='')}?alt=media",
                                    timeout=600)
        response.raise_for_status()
        return response.content

    @property
    def instance_url(self):
        return f"{COMPUTE}/projects/{self.state['project']}/zones/{self.state['zone']}/instances/{self.state['vm']}"

    def bundle(self, plan, trace, bigquery):
        """Source allowlist as in launch_driver; no keys, local configs, caches or results."""
        files = set()
        for directory in ["sebs", "benchmarks", "dockerfiles", "tools", "evaluation"]:
            for path in (ROOT / directory).rglob("*"):
                if path.is_file() and not path.is_symlink() and "__pycache__" not in path.parts \
                        and path.suffix not in {".pyc", ".pyo", ".log", ".zip", ".gz"}:
                    files.add(path)
        for name in ["pyproject.toml", "README.md", "LICENSE.md", "configs/systems.json"]:
            files.add(ROOT / name)
        generated = {"comparison/private-driver.json": plan, "comparison/bigquery.json": bigquery or {}}
        for workload in [*WORKLOADS, *PG_WORKLOADS]:
            for count in (10, 100):
                generated[f"comparison/traces/{workload}-{count}.json"] = workload_trace(trace, workload, count)
        generated = {name: json.dumps(value, indent=2).encode() for name, value in generated.items()}
        if "pg_secret" in plan:
            generated.update(package_files())
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz") as archive:
            for path in sorted(files):
                archive.add(path, arcname=str(path.relative_to(ROOT)), recursive=False)
            for name, data in generated.items():
                info = tarfile.TarInfo(name)
                info.mode = 0o644
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
        return stream.getvalue()

    def launch(self, plan, trace, bigquery, account, machine_type="e2-standard-2",
               server=None, tags=()):
        if self.state is not None:
            raise RuntimeError("A driver is already recorded in " + str(self.folder))
        sid = uuid.uuid4().hex[:8]
        project, zone = plan["project"], plan["zone"]
        self.state = {"project": project, "zone": zone, "region": plan["region"], "vm": "sebs-sql-driver-" + sid,
                      "bucket": "sebs-sql-driver-" + sid, "request_id": str(uuid.uuid4()),
                      "study": plan.get("study") or ("postgresql" if "pg_secret" in plan else "duckdb")}
        if server:
            self.state["server"] = {key: server[key] for key in ("vm", "endpoint")}
            plan = {**plan, "server": self.state["server"]}
        self.folder.mkdir(parents=True, exist_ok=True)
        (self.folder / "driver.json").write_text(json.dumps(self.state, indent=2) + "\n")
        self.request("POST", f"{STORAGE}/b?project={project}", json={
            "name": self.state["bucket"], "location": plan["region"],
            "iamConfiguration": {"uniformBucketLevelAccess": {"enabled": True},
                                 "publicAccessPrevention": "enforced"}})
        raw = self.bundle(plan, trace, bigquery)
        digest = hashlib.sha256(raw).hexdigest()
        self.upload(f"bundles/{digest}.tar.gz", raw)
        metadata = {"startup-script": STARTUP, "sebs-bucket": self.state["bucket"],
                    "sebs-bundle": f"bundles/{digest}.tar.gz", "sebs-bundle-sha256": digest,
                    "block-project-ssh-keys": "TRUE"}
        if server:
            metadata["sebs-token"] = server["token"]
        body = {
            "name": self.state["vm"], "machineType": f"zones/{zone}/machineTypes/{machine_type}",
            "labels": {"sebs-experiment": "sql-driver"}, "scheduling": scheduling(),
            # the PostgreSQL firewall admits only the clients' tag
            "tags": {"items": list(tags)},
            "disks": [{"boot": True, "autoDelete": True, "initializeParams": {
                "sourceImage": IMAGE, "diskSizeGb": "30", "diskType": f"zones/{zone}/diskTypes/pd-balanced"}}],
            "networkInterfaces": [{"subnetwork": f"regions/{plan['region']}/subnetworks/default",
                                   "accessConfigs": [{"type": "ONE_TO_ONE_NAT", "name": "External NAT"}]}],
            # the deployment account, attached instead of a copied key
            "serviceAccounts": [{"email": account, "scopes": ["https://www.googleapis.com/auth/cloud-platform"]}],
            "metadata": {"items": [{"key": k, "value": v} for k, v in metadata.items()]},
        }
        self.wait(self.request(
            "POST", f"{COMPUTE}/projects/{project}/zones/{zone}/instances?requestId={self.state['request_id']}",
            json=body))
        print("Driver VM created; it installs SeBS on first boot. Check status before submitting.")

    def ready(self):
        if not self.exists("status/bootstrap.json"):
            return "booting"
        return json.loads(self.download("status/bootstrap.json"))["state"]

    def submit(self, run_id, workload, count, repetitions=None, delete_after=False):
        if self.ready() != "ready":
            raise RuntimeError("Driver is not ready: " + self.ready())
        marker = self.folder / "runs" / (run_id + ".json")
        if marker.exists():
            raise RuntimeError("Run already submitted; use another run ID: " + run_id)
        server = self.state.get("server")
        if self.state.get("study") == "coldwarm":
            # one task; count is the number of rounds per query
            tasks = [{"id": "coldwarm/run-1/gcp-function", "backend": "gcp-coldwarm", "workload": "coldwarm",
                      "count": repetitions or 10}]
        elif self.state.get("study") == "postgresql":
            # direct first on odd repetitions, as in the AWS study
            tasks = make_tasks(workload, count, repetitions, ["gcp-pg-direct", "gcp-pg-function"], PG_WORKLOADS)
        else:
            backends = (["gcp-vm"] if server else []) + ["gcp-function", "bigquery"]
            tasks = make_tasks(workload, count, repetitions, backends)
        delete = []
        if delete_after:
            # the driver last, as it runs the job
            names = ([server["vm"]] if server else []) + [self.state["vm"]]
            delete = [f"{COMPUTE}/projects/{self.state['project']}/zones/{self.state['zone']}/instances/{name}"
                      for name in names]
        script = job_script(run_id, tasks, self.state["bucket"], delete).encode()
        command = {"id": "run-" + run_id, "object": f"commands/run-{run_id}.sh",
                   "sha256": hashlib.sha256(script).hexdigest(), "timeout": 12 * 3600}
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(json.dumps({"tasks": tasks, "command": command}, indent=2) + "\n")
        self.upload(command["object"], script)
        instance = self.request("GET", self.instance_url)
        items = [i for i in instance["metadata"].get("items", []) if i["key"] != "sebs-command"]
        items.append({"key": "sebs-command", "value": json.dumps(command)})
        self.wait(self.request("POST", self.instance_url + "/setMetadata",
                               json={"fingerprint": instance["metadata"]["fingerprint"], "items": items}))
        print(f"Submitted {len(tasks)} runs as {run_id}")

    def status(self, run_id):
        submitted = json.loads((self.folder / "runs" / (run_id + ".json")).read_text())
        done = [t["id"] for t in submitted["tasks"]
                if self.exists(f"results/{run_id}/{t['id'].replace('/', '_')}.tar.gz")]
        finished = self.exists(f"status/finished-{run_id}") or self.exists(f"commands/run-{run_id}.result.json")
        return {"runs": len(submitted["tasks"]), "uploaded": len(done), "job_finished": finished}

    def collect(self, run_id):
        submitted = json.loads((self.folder / "runs" / (run_id + ".json")).read_text())
        target = self.folder / "runs" / run_id
        for task in submitted["tasks"]:
            name = f"results/{run_id}/{task['id'].replace('/', '_')}.tar.gz"
            if self.exists(name):
                with tarfile.open(fileobj=io.BytesIO(self.download(name))) as archive:
                    archive.extractall(target, filter="data")
        return target

    def remove(self):
        self.wait(self.request("DELETE", self.instance_url, allowed=(404,)))
        while True:
            listing = self.request("GET", f"{STORAGE}/b/{self.state['bucket']}/o", allowed=(404,))
            if not listing or not listing.get("items"):
                break
            for item in listing["items"]:
                self.request("DELETE", f"{STORAGE}/b/{self.state['bucket']}/o/{quote(item['name'], safe='')}",
                             allowed=(404,))
        self.request("DELETE", f"{STORAGE}/b/{self.state['bucket']}", allowed=(404,))
        (self.folder / "driver.json").rename(self.folder / f"driver-removed-{int(time.time())}.json")
        print("Driver VM and bucket removed; local results kept.")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--state-dir", type=Path, default=STATE)
    sub = parser.add_subparsers(dest="command", required=True)
    launch = sub.add_parser("launch")
    launch.add_argument("--plan", type=Path, required=True)
    launch.add_argument("--trace", type=Path, required=True)
    launch.add_argument("--bigquery-state", type=Path)
    launch.add_argument("--service-account", required=True)
    launch.add_argument("--server-state", type=Path, help="service.json of evaluation.sql.gcp_service")
    launch.add_argument("--tag", action="append", default=[], help="network tag, e.g. the PostgreSQL client tag")
    for name in ("submit", "status", "collect"):
        command = sub.add_parser(name)
        command.add_argument("--run-id", required=True)
        if name == "submit":
            command.add_argument("--workload", choices=[*WORKLOADS, *PG_WORKLOADS, "all"], default="all")
            command.add_argument("--count", type=int, choices=[10, 100], default=100)
            command.add_argument("--repetitions", type=int)
            command.add_argument("--delete-after", action="store_true", help="delete the VMs when the job ends")
    sub.add_parser("ready")
    sub.add_parser("remove")
    args = parser.parse_args()
    driver = Driver(args.state_dir)
    if args.command == "launch":
        driver.launch(json.loads(args.plan.read_text()), json.loads(args.trace.read_text()),
                      json.loads(args.bigquery_state.read_text()) if args.bigquery_state else None,
                      args.service_account,
                      server=json.loads(args.server_state.read_text()) if args.server_state else None,
                      tags=args.tag)
    elif args.command == "ready":
        print(driver.ready())
    elif args.command == "submit":
        driver.submit(args.run_id, args.workload, args.count, args.repetitions, args.delete_after)
    elif args.command == "status":
        print(json.dumps(driver.status(args.run_id), indent=2))
    elif args.command == "collect":
        print("Results in", driver.collect(args.run_id))
    else:
        driver.remove()


if __name__ == "__main__":
    main()

"""Run the function family of the GCP study through the native SeBS `sql-parallel` experiment.

The GCP counterpart of `parallel_sebs_driver.py`: the function deployed by SeBS is frozen in
an attachment, and a driver VM in the region installs the same SeBS source and runs
`sebs experiment invoke sql-parallel --attachment`. The SeBS GCP HTTP trigger sends no
credentials, so the function keeps SeBS's public invoker binding during the run, as the
Azure endpoint did. The driver has an external IP only to install SeBS with pip.
"""
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import time
import urllib.parse
import uuid

from evaluation.sql.gcp_parallel import COMPUTE, IAM, IMAGE, MAX_SECONDS, ROOT, RUN, STORAGE, Study
from evaluation.sql.parallel_sebs_driver import DEPS, bundle

GCP_DEPS = ["pycurl", "boto3", "google-auth", "google-cloud-storage", "google-api-python-client",
            "google-cloud-monitoring", "google-cloud-logging", "google-cloud-datastore", "google-cloud-build"]
FILES = ["source.tar.gz", "requirements.txt", "config.json", "attachment.json", "gcp_parallel_sebs_runner.py"]


def attachment(session, cached, input_, expected, project, region):
    """Freeze the deployed function, its input objects and the reference answers."""
    # SeBS deploys gen2 functions as Cloud Run services
    name = f"projects/{project}/locations/{region}/services/{cached['name'].replace('_', '-')}"
    live = session.request("GET", f"{RUN}/{name}")
    input_ = {k: v for k, v in input_.items() if k != "queries"}
    bucket = input_["bucket"]["bucket"]
    objects = []
    for key in sorted({key for keys in input_["tables"].values() for key in keys}):
        head = session.request("GET", f"{STORAGE}/b/{bucket}/o/{urllib.parse.quote(key, safe='')}")
        objects.append({"key": key, "bytes": int(head["size"]), "md5": head["md5Hash"], "generation": head["generation"]})
    return {"schema_version": 1, "provider": "gcp", "project": project, "region": region,
            "deployment": {"name": "gcp", "region": region, "credentials": {"project_id": project}},
            "function_id": name, "function": cached, "revision": live["latestReadyRevision"], "endpoint": live["uri"],
            "memory_mib": cached["config"]["memory"], "vcpus": cached["deployment_config"]["vcpus"],
            "input": input_, "input_identity": hashlib.sha256(json.dumps(input_, sort_keys=True).encode()).hexdigest(),
            "input_objects": objects, "expected": expected}


def experiment_config(base, queries, workers, repetitions):
    experiments = json.loads(json.dumps(base["experiments"]))
    experiments.update(update_code=False, update_storage=False)
    experiments["sql-parallel"].update(queries=queries, workers=workers, repetitions=repetitions)
    experiments["benchmark-inputs"]["710.sql-query"]["queries"] = queries
    return {"experiments": experiments, "deployment": {"name": "gcp"}}


def driver_script(bucket, prefix):
    fetch = "\n".join(
        f"curl -fsS -H \"Authorization: Bearer $TOKEN\" -o /opt/sebs/{name} "
        f"'{STORAGE}/b/{bucket}/o/{urllib.parse.quote(prefix + name, safe='')}?alt=media'" for name in FILES)
    return f"""#!/bin/bash
set -euo pipefail
if test -f /opt/sebs/started; then exit 0; fi
trap 'echo SEBS_FAILED > /dev/ttyS0' ERR
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q python3-venv python3-dev gcc libcurl4-openssl-dev libssl-dev
mkdir -p /opt/sebs/repo
TOKEN=$(curl -fsS -H 'Metadata-Flavor: Google' \\
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \\
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
{fetch}
tar -xzf /opt/sebs/source.tar.gz -C /opt/sebs/repo
python3 -m venv /opt/sebs/venv
/opt/sebs/venv/bin/pip install -q --prefer-binary 'setuptools>=77' wheel -r /opt/sebs/requirements.txt
/opt/sebs/venv/bin/pip install -q --no-deps --no-build-isolation -e /opt/sebs/repo
/opt/sebs/venv/bin/pip freeze > /opt/sebs/freeze.txt
cd /opt/sebs/repo
/opt/sebs/venv/bin/sebs experiment invoke sql-parallel --config /opt/sebs/config.json \\
  --attachment /opt/sebs/attachment.json --attachment-check-only --output-dir /opt/sebs/check > /opt/sebs/check.log 2>&1
touch /opt/sebs/started
echo SEBS_READY > /dev/ttyS0
nohup /opt/sebs/venv/bin/python /opt/sebs/gcp_parallel_sebs_runner.py {bucket} {prefix} > /opt/sebs/runner.log 2>&1 &
"""


class NativeStudy(Study):
    def prepare(self, cached, input_, expected, base_config, settings, project, region, zone):
        if self.state is not None:
            raise RuntimeError("study already prepared: " + str(self.path))
        sid = uuid.uuid4().hex[:6]
        bucket = input_["bucket"]["bucket"]
        self.state = {"id": sid, "project": project, "region": region, "zone": zone, "bucket": bucket,
                      "prefix": f"gcp-parallel-sebs/{sid}/", "account": f"sebs-nat-{sid}@{project}.iam.gserviceaccount.com",
                      "input": input_, "vms": [], "jobs": []}
        self.save()
        self.request("POST", f"{IAM}/projects/{project}/serviceAccounts",
                     json={"accountId": f"sebs-nat-{sid}", "serviceAccount": {"displayName": "SeBS native SQL parallel"}})
        self.bucket_role("serviceAccount:" + self.state["account"], True)
        frozen = attachment(self, cached, input_, expected, project, region)
        self.state["function_id"] = frozen["function_id"]
        self.function_viewer(True)
        local = self.folder / "bundle"
        local.mkdir(parents=True, exist_ok=True)
        source = bundle(ROOT, local / "source.tar.gz")
        requirements = [f"{name}=={version(name)}" for name in DEPS + GCP_DEPS]
        (local / "requirements.txt").write_text("\n".join(requirements) + "\n")
        (local / "attachment.json").write_text(json.dumps(frozen, indent=2) + "\n")
        (local / "config.json").write_text(json.dumps(experiment_config(base_config, **settings), indent=2) + "\n")
        (local / "gcp_parallel_sebs_runner.py").write_bytes((ROOT / "evaluation/sql/gcp_parallel_sebs_runner.py").read_bytes())
        for name in FILES:
            self.upload(name, (local / name).read_bytes())
        self.state.update(source_sha256=source, revision=frozen["revision"], endpoint=frozen["endpoint"])
        self.save()
        print("prepared native study", sid)

    def function_viewer(self, add):
        """Read access to the one service, for the attachment's live check."""
        url = f"{RUN}/{self.state['function_id']}"
        member = "serviceAccount:" + self.state["account"]
        for attempt in range(20):
            policy = self.request("GET", url + ":getIamPolicy")
            bindings = [b for b in policy.get("bindings", []) if b["role"] != "roles/run.viewer"]
            viewers = next((b["members"] for b in policy.get("bindings", []) if b["role"] == "roles/run.viewer"), [])
            viewers = sorted(set(viewers) | {member}) if add else [m for m in viewers if m != member]
            if viewers:
                bindings.append({"role": "roles/run.viewer", "members": viewers})
            body = {"policy": {"bindings": bindings, "etag": policy.get("etag")}}
            if self.request("POST", url + ":setIamPolicy", allowed=(400,), json=body) is not None:
                return
            time.sleep(3)
        raise RuntimeError("could not change the function policy")

    def create(self, name, machine, driver=True):
        zone = self.state["zone"]
        body = {
            "name": name, "machineType": f"zones/{zone}/machineTypes/{machine}",
            "labels": {"sebs-experiment": "sql-parallel-native", "sebs-study": self.state["id"]},
            "scheduling": {"maxRunDuration": {"seconds": str(MAX_SECONDS)}, "instanceTerminationAction": "DELETE"},
            "disks": [{"boot": True, "autoDelete": True, "initializeParams": {
                "sourceImage": IMAGE, "diskSizeGb": "20", "diskType": f"zones/{zone}/diskTypes/pd-balanced"}}],
            "networkInterfaces": [{"subnetwork": f"regions/{self.state['region']}/subnetworks/default",
                                   "accessConfigs": [{"type": "ONE_TO_ONE_NAT", "name": "pip"}]}],
            "serviceAccounts": [{"email": self.state["account"],
                                 "scopes": ["https://www.googleapis.com/auth/cloud-platform"]}],
            "metadata": {"items": [{"key": "startup-script", "value": driver_script(self.state["bucket"], self.state["prefix"])},
                                   {"key": "block-project-ssh-keys", "value": "TRUE"}]},
        }
        url = f"{COMPUTE}/projects/{self.state['project']}/zones/{zone}/instances"
        for attempt in range(20):
            operation = self.request("POST", url, allowed=(400,) if attempt < 19 else (), json=body)
            if operation is not None:
                break
            time.sleep(5)
        self.state["vms"].append({"name": name, "machine": machine, "driver": True})
        self.save()
        return operation

    def fetch(self, name):
        key = urllib.parse.quote(self.state["prefix"] + "out/" + name, safe="")
        response = self.session.request("GET", f"{STORAGE}/b/{self.state['bucket']}/o/{key}?alt=media", timeout=300)
        return response.content if response.ok else None

    def collect(self, folder):
        folder = Path(folder)
        for name in ["runner-status.json", "cli.log", "check.log", "freeze.txt", "sql-parallel/status.json",
                     "sql-parallel/trace.json", "sql-parallel/tasks.json", "sql-parallel/runs.json",
                     "sql-parallel/invocations.json", "sql-parallel/task-journal.jsonl", "out.log"]:
            data = self.fetch(name)
            if data is not None:
                (folder / name).parent.mkdir(parents=True, exist_ok=True)
                (folder / name).write_bytes(data)

    def cleanup(self):
        self.delete_vms()
        bucket, prefix = self.state["bucket"], self.state["prefix"]
        listing = self.request("GET", f"{STORAGE}/b/{bucket}/o?prefix={urllib.parse.quote(prefix, safe='')}")
        for item in listing.get("items", []):
            self.request("DELETE", f"{STORAGE}/b/{bucket}/o/{urllib.parse.quote(item['name'], safe='')}", allowed=(404,))
        self.function_viewer(False)
        self.bucket_role("serviceAccount:" + self.state["account"], False)
        self.request("DELETE", f"{IAM}/projects/{self.state['project']}/serviceAccounts/{self.state['account']}",
                     allowed=(404,))

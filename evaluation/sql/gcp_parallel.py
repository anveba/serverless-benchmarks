"""Run the distributed SQL study on GCP: Cloud Function, a cluster of small VMs, larger VMs.

The GCP counterpart of the AWS `parallel_ec2*` helpers, with the same allocations:
small workers are n2-standard-2 with the service capped at 3008 MiB and DuckDB at 1536 MB,
the larger VMs are n2-standard-16 and n2-standard-32 with a small (3008 MiB / 1536 MB) and
an aggregate (24064 MiB / 12288 MB) memory service. VMs get no external IP; they reach
Cloud Storage through Private Google Access and need nothing from the internet. A
coordinator on a driver VM runs the jobs (gcp_parallel_driver.py).

Used from a study script: Study.prepare, launch, job, status, collect, cleanup.
"""
import inspect
import json
from pathlib import Path
import secrets
import time
import urllib.parse
import uuid

import google.auth
from google.auth.transport.requests import AuthorizedSession

from evaluation.sql.parallel_ec2_replay_worker import rows_match
from sebs.experiments.sql_parallel import parallel_query, schedule, split_files

ROOT = Path(__file__).resolve().parents[2]
COMPUTE = "https://compute.googleapis.com/compute/v1"
STORAGE = "https://storage.googleapis.com/storage/v1"
UPLOAD = "https://storage.googleapis.com/upload/storage/v1"
IAM = "https://iam.googleapis.com/v1"
RUN = "https://run.googleapis.com/v2"
IMAGE = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
# GCP deletes every VM of the study after this, whatever happens on the laptop
MAX_SECONDS = 8 * 3600
SMALL = {"memory_mib": 3008, "duckdb_mb": 1536}
AGGREGATE = {"memory_mib": 24064, "duckdb_mb": 12288}


def plans_source():
    source = "\n\n".join(inspect.getsource(f) for f in (split_files, parallel_query, schedule))
    return "import math\n\n\n" + source + "\n\n" + inspect.getsource(rows_match)


def services_for(machine):
    """One worker service on small VMs; both memory profiles on the larger VMs."""
    if machine == "n2-standard-2":
        return [{"port": 8081, **SMALL}]
    return [{"port": 8081, **SMALL}, {"port": 8082, **AGGREGATE}]


def startup_script(bucket, prefix, services, driver=False):
    files = ["gcp_parallel_driver.py", "plans.py"] if driver else ["package.zip", "gcp_parallel_worker.py", "config.json"]
    fetch = "\n".join(
        f"curl -fsS -H \"Authorization: Bearer $TOKEN\" -o /opt/sebs/{name} "
        f"'https://storage.googleapis.com/storage/v1/b/{bucket}/o/{urllib.parse.quote(prefix + name, safe='')}?alt=media'"
        for name in files)
    if driver:
        units = [("sebs-driver", f"/usr/bin/python3 /opt/sebs/gcp_parallel_driver.py {bucket} {prefix}", "")]
    else:
        units = [(f"sebs-worker-{s['port']}",
                  f"/usr/bin/python3 /opt/sebs/gcp_parallel_worker.py --root /opt/sebs --port {s['port']} "
                  f"--threads 2 --memory-limit-mb {s['duckdb_mb']}",
                  f"MemoryMax={s['memory_mib']}M\nMemorySwapMax=0") for s in services]
    unit_files = "\n".join(f"""cat > /etc/systemd/system/{name}.service <<'SEBS_UNIT'
[Service]
User=sebs
WorkingDirectory=/opt/sebs
Environment=PYTHONUNBUFFERED=1 HOME=/opt/sebs
ExecStart={command}
{limits}
Restart=no
SEBS_UNIT""" for name, command, limits in units)
    unpack = "" if driver else ("python3 -c \"import zipfile; zipfile.ZipFile('/opt/sebs/package.zip').extractall('/opt/sebs/package')\"\n"
                                "rm /opt/sebs/package.zip")
    return f"""#!/bin/bash
set -euo pipefail
if test -f /opt/sebs/ready; then echo SEBS_READY; exit 0; fi
trap 'echo SEBS_FAILED > /dev/ttyS0' ERR
TOKEN=$(curl -fsS -H 'Metadata-Flavor: Google' \\
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \\
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
id sebs >/dev/null 2>&1 || useradd --system --home-dir /opt/sebs --shell /usr/sbin/nologin sebs
mkdir -p /opt/sebs
{fetch}
{unpack}
chown -R sebs:sebs /opt/sebs
{unit_files}
systemctl daemon-reload
for unit in {' '.join(name for name, _, _ in units)}; do systemctl start $unit; done
touch /opt/sebs/ready
echo SEBS_READY > /dev/ttyS0
"""


class Study:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.path = self.folder / "study.json"
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        self.session = AuthorizedSession(credentials)
        self.state = json.loads(self.path.read_text()) if self.path.exists() else None

    def request(self, method, url, allowed=(), **kwargs):
        response = self.session.request(method, url, timeout=300, **kwargs)
        if response.status_code in allowed:
            return None
        if not response.ok:
            raise RuntimeError(f"{method} {url.split('?')[0]} failed ({response.status_code}): {response.text[:400]}")
        return response.json() if response.content else {}

    def wait(self, operation):
        while operation and operation.get("status") != "DONE":
            time.sleep(3)
            operation = self.request("GET", operation["selfLink"])
        if operation and "error" in operation:
            raise RuntimeError(json.dumps(operation["error"])[:400])

    def save(self):
        self.folder.mkdir(parents=True, exist_ok=True)
        self.path.touch(mode=0o600)
        self.path.write_text(json.dumps(self.state, indent=2) + "\n")

    def upload(self, name, data):
        key = self.state["prefix"] + name
        self.request("POST", f"{UPLOAD}/b/{self.state['bucket']}/o?uploadType=media&name="
                     + urllib.parse.quote(key, safe=""), data=data,
                     headers={"Content-Type": "application/octet-stream"})

    @property
    def subnet(self):
        return f"{COMPUTE}/projects/{self.state['project']}/regions/{self.state['region']}/subnetworks/default"

    def bucket_role(self, member, add):
        url = f"{STORAGE}/b/{self.state['bucket']}/iam"
        for attempt in range(30):
            policy = self.request("GET", url)
            bindings = [b for b in policy.get("bindings", []) if b["role"] != "roles/storage.objectAdmin"]
            admins = next((b["members"] for b in policy.get("bindings", []) if b["role"] == "roles/storage.objectAdmin"), [])
            admins = sorted(set(admins) | {member}) if add else [m for m in admins if m != member]
            policy["bindings"] = bindings + ([{"role": "roles/storage.objectAdmin", "members": admins}] if admins else [])
            # a new service account takes a few seconds to become visible
            if self.request("PUT", url, allowed=(400, 409, 412), json=policy) is not None:
                return
            time.sleep(3)
        raise RuntimeError("could not change the bucket policy")

    def prepare(self, trace, package, project, region, zone, function=None):
        if self.state is not None:
            raise RuntimeError("study already prepared: " + str(self.path))
        sid = uuid.uuid4().hex[:6]
        bucket = trace["input"]["bucket"]["bucket"]
        self.state = {"id": sid, "project": project, "region": region, "zone": zone, "bucket": bucket,
                      "prefix": f"gcp-parallel/{sid}/", "account": f"sebs-par-{sid}@{project}.iam.gserviceaccount.com",
                      "secret": secrets.token_urlsafe(32), "input": trace["input"], "vms": [], "jobs": []}
        self.save()
        self.request("POST", f"{IAM}/projects/{project}/serviceAccounts",
                     json={"accountId": f"sebs-par-{sid}", "serviceAccount": {"displayName": "SeBS SQL parallel study"}})
        self.bucket_role("serviceAccount:" + self.state["account"], True)
        subnet = self.request("GET", self.subnet)
        self.state["private_google_access_before"] = subnet.get("privateIpGoogleAccess", False)
        self.save()
        if not self.state["private_google_access_before"]:
            self.wait(self.request("POST", self.subnet + "/setPrivateIpGoogleAccess",
                                   json={"privateIpGoogleAccess": True}))
        if function:
            self.grant_invoker(function)
        files = {"package.zip": Path(package).read_bytes(),
                 "gcp_parallel_worker.py": (ROOT / "evaluation/sql/gcp_parallel_worker.py").read_bytes(),
                 "gcp_parallel_driver.py": (ROOT / "evaluation/sql/gcp_parallel_driver.py").read_bytes(),
                 "plans.py": plans_source().encode(),
                 "config.json": json.dumps({"input": trace["input"]}).encode()}
        for name, data in files.items():
            self.upload(name, data)
        print("prepared study", sid)

    def grant_invoker(self, function):
        """Only the study's service account may call the function."""
        url = f"{RUN}/projects/{self.state['project']}/locations/{self.state['region']}/services/{function['service']}"
        policy = self.request("GET", url + ":getIamPolicy")
        bindings = [{**b, "members": [m for m in b["members"] if m not in ("allUsers", "allAuthenticatedUsers")]}
                    for b in policy.get("bindings", [])]
        bindings = [b for b in bindings if b["members"]]
        bindings.append({"role": "roles/run.invoker", "members": ["serviceAccount:" + self.state["account"]]})
        for attempt in range(20):
            if self.request("POST", url + ":setIamPolicy", allowed=(400,),
                            json={"policy": {"bindings": bindings, "etag": policy["etag"]}}) is not None:
                break
            time.sleep(3)
        self.state["function"] = function
        self.save()

    def create(self, name, machine, driver=False):
        zone = self.state["zone"]
        script = startup_script(self.state["bucket"], self.state["prefix"], services_for(machine), driver)
        body = {
            "name": name, "machineType": f"zones/{zone}/machineTypes/{machine}",
            "labels": {"sebs-experiment": "sql-parallel", "sebs-study": self.state["id"]},
            "scheduling": {"maxRunDuration": {"seconds": str(MAX_SECONDS)}, "instanceTerminationAction": "DELETE"},
            # SSD class like the gp3 / Premium SSD disks on AWS and Azure; workers write intermediates here
            "disks": [{"boot": True, "autoDelete": True, "initializeParams": {
                "sourceImage": IMAGE, "diskSizeGb": "10", "diskType": f"zones/{zone}/diskTypes/pd-balanced"}}],
            # no external IP: storage through Private Google Access, nothing else is needed
            "networkInterfaces": [{"subnetwork": f"regions/{self.state['region']}/subnetworks/default"}],
            "serviceAccounts": [{"email": self.state["account"],
                                 "scopes": ["https://www.googleapis.com/auth/cloud-platform"]}],
            "metadata": {"items": [{"key": "startup-script", "value": script},
                                   {"key": "sebs-token", "value": self.state["secret"]},
                                   {"key": "block-project-ssh-keys", "value": "TRUE"}]},
        }
        url = f"{COMPUTE}/projects/{self.state['project']}/zones/{zone}/instances"
        for attempt in range(20):
            # the service account may not be usable for a few seconds after creation
            operation = self.request("POST", url, allowed=(400,) if attempt < 19 else (), json=body)
            if operation is not None:
                break
            time.sleep(5)
        self.state["vms"].append({"name": name, "machine": machine, "driver": driver})
        self.save()
        return operation

    def instance(self, name):
        return f"{COMPUTE}/projects/{self.state['project']}/zones/{self.state['zone']}/instances/{name}"

    def launch(self, names, machine, driver=False):
        operations = [self.create(name, machine, driver) for name in names]
        for operation in operations:
            self.wait(operation)
        for attempt in range(80):
            states = {name: self.serial(name) for name in names}
            if all(state == "ready" for state in states.values()):
                break
            if "failed" in states.values():
                raise RuntimeError("VM setup failed: " + json.dumps(states))
            time.sleep(10)
        else:
            raise RuntimeError("VMs not ready: " + json.dumps(states))
        nodes = []
        for name in names:
            ip = self.request("GET", self.instance(name))["networkInterfaces"][0]["networkIP"]
            nodes.append({"name": name, "ip": ip, "port": 8081})
        return nodes

    def serial(self, name):
        output = self.request("GET", self.instance(name) + "/serialPort", allowed=(400, 404))
        text = (output or {}).get("contents", "")
        return "ready" if "SEBS_READY" in text else "failed" if "SEBS_FAILED" in text else "booting"

    def job(self, name, settings):
        if any(job["name"] == name for job in self.state["jobs"]):
            raise RuntimeError("job exists: " + name)
        settings = {"job": name, "input": self.state["input"], "secret": self.state["secret"],
                    "stage_prefix": f"sql-parallel-gcp/{self.state['id']}/{name}", **settings}
        self.upload(f"jobs/{name}/settings.json", json.dumps(settings).encode())
        self.state["jobs"].append({"name": name, "family": settings["family"], "cases": len(settings["cases"])})
        self.save()

    def status(self, name):
        key = urllib.parse.quote(self.state["prefix"] + f"jobs/{name}/status.json", safe="")
        return self.request("GET", f"{STORAGE}/b/{self.state['bucket']}/o/{key}?alt=media", allowed=(404,))

    def collect(self):
        for job in self.state["jobs"]:
            folder = self.folder / "jobs" / job["name"]
            folder.mkdir(parents=True, exist_ok=True)
            for name in ("status.json", "runs.json", "tasks.json"):
                key = urllib.parse.quote(self.state["prefix"] + f"jobs/{job['name']}/{name}", safe="")
                data = self.request("GET", f"{STORAGE}/b/{self.state['bucket']}/o/{key}?alt=media", allowed=(404,))
                if data is not None:
                    (folder / name).write_text(json.dumps(data, indent=2) + "\n")

    def delete_vms(self, driver=None):
        targets = [vm for vm in self.state["vms"] if not vm.get("deleted") and (driver is None or vm["driver"] == driver)]
        operations = [self.request("DELETE", self.instance(vm["name"]), allowed=(404,)) for vm in targets]
        for operation in operations:
            self.wait(operation)
        for vm in targets:
            vm["deleted"] = True
        self.save()

    def cleanup(self):
        self.upload("jobs/stop", b"")
        self.delete_vms()
        bucket = self.state["bucket"]
        stages = self.state["input"]["bucket"]["output"] + f"/sql-parallel-gcp/{self.state['id']}/"
        for prefix in (self.state["prefix"], stages):
            page = ""
            while True:
                listing = self.request("GET", f"{STORAGE}/b/{bucket}/o?prefix={urllib.parse.quote(prefix, safe='')}{page}")
                for item in listing.get("items", []):
                    self.request("DELETE", f"{STORAGE}/b/{bucket}/o/{urllib.parse.quote(item['name'], safe='')}",
                                 allowed=(404,))
                if "nextPageToken" not in listing:
                    break
                page = "&pageToken=" + listing["nextPageToken"]
        self.bucket_role("serviceAccount:" + self.state["account"], False)
        self.request("DELETE", f"{IAM}/projects/{self.state['project']}/serviceAccounts/{self.state['account']}",
                     allowed=(404,))
        if not self.state["private_google_access_before"]:
            self.wait(self.request("POST", self.subnet + "/setPrivateIpGoogleAccess",
                                   json={"privateIpGoogleAccess": False}))
        self.state.pop("secret", None)
        self.state["cleaned"] = time.time()
        self.save()
        print("cleaned up study", self.state["id"])

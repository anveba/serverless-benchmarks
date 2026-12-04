"""Always-on DuckDB VM on GCP, the counterpart of the EC2 and Azure SQL VMs.

It runs evaluation/sql/service.py with a service account that can only read the benchmark bucket.

    python -m evaluation.sql.gcp_service launch --plan PLAN --trace TRACE
    python -m evaluation.sql.gcp_service status
    python -m evaluation.sql.gcp_service remove
"""
import argparse
import base64
import json
from pathlib import Path
import secrets
import time
import uuid

import google.auth
from google.auth.transport.requests import AuthorizedSession

from evaluation.sql.service import QUERY_FILE, ROOT

STATE = ROOT / "results" / "gcp-vm-study"
COMPUTE = "https://compute.googleapis.com/compute/v1"
STORAGE = "https://storage.googleapis.com/storage/v1"
IAM = "https://iam.googleapis.com/v1"
IMAGE = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
MACHINE = "n2-standard-2"
PORT = 8080
# same settings as the EC2 service
SETTINGS = "--workers 2 --threads 2 --memory-limit 1536MB"
# GCP deletes the VMs of a study after this, whatever happens to the driver
MAX_SECONDS = 10 * 3600


def scheduling():
    return {"maxRunDuration": {"seconds": str(MAX_SECONDS)}, "instanceTerminationAction": "DELETE"}


def startup_script(manifest):
    files = {
        "evaluation/__init__.py": b"",
        "evaluation/sql/__init__.py": b"",
        "evaluation/sql/service.py": (ROOT / "evaluation/sql/service.py").read_bytes(),
        str(QUERY_FILE.relative_to(ROOT)): QUERY_FILE.read_bytes(),
        "manifest.json": json.dumps(manifest).encode(),
    }
    copies = "\n".join(
        f"install -D /dev/null '{name}' && echo '{base64.b64encode(data).decode()}' | base64 -d > '{name}'"
        for name, data in files.items())
    return f"""#!/bin/bash
set -euo pipefail
if test -f /opt/sebs-sql/ready; then exit 0; fi
trap 'echo SEBS_SQL_FAILED' ERR
apt-get update
apt-get install -y python3-venv
id sebs >/dev/null 2>&1 || useradd --create-home --shell /usr/sbin/nologin sebs
mkdir -p /opt/sebs-sql/repo
cd /opt/sebs-sql/repo
{copies}
python3 -m venv /opt/sebs-sql/venv
/opt/sebs-sql/venv/bin/pip install duckdb==2.0.0
metadata() {{
  curl -fsS -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/$1"
}}
ADDRESS=$(metadata network-interfaces/0/ip)
(umask 077; echo "SEBS_SQL_SERVICE_TOKEN=$(metadata attributes/sebs-token)" > /opt/sebs-sql/service.env)
cat > /etc/systemd/system/sebs-sql.service <<SEBS_UNIT
[Unit]
Description=SeBS persistent SQL comparison service
After=network-online.target

[Service]
User=sebs
WorkingDirectory=/opt/sebs-sql/repo
Environment=PYTHONUNBUFFERED=1
EnvironmentFile=/opt/sebs-sql/service.env
ExecStart=/opt/sebs-sql/venv/bin/python -m evaluation.sql.service --manifest manifest.json --storage gcs \
--install-extensions --host $ADDRESS --port {PORT} {SETTINGS}
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
SEBS_UNIT
systemctl daemon-reload
systemctl enable --now sebs-sql
for attempt in $(seq 1 60); do
  if (set +o pipefail; . /opt/sebs-sql/service.env; curl -fs -H "Authorization: Bearer $SEBS_SQL_SERVICE_TOKEN" \
      "http://$ADDRESS:{PORT}/health" >/dev/null); then
    touch /opt/sebs-sql/ready
    echo SEBS_SQL_READY
    exit 0
  fi
  sleep 3
done
echo SEBS_SQL_FAILED
exit 1
"""


class Service:
    def __init__(self, folder=STATE):
        self.path = Path(folder) / "service.json"
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        self.session = AuthorizedSession(credentials)
        self.state = json.loads(self.path.read_text()) if self.path.exists() else None

    def request(self, method, url, allowed=(), **kwargs):
        response = self.session.request(method, url, timeout=120, **kwargs)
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

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(mode=0o600)
        self.path.write_text(json.dumps(self.state, indent=2) + "\n")

    @property
    def instance_url(self):
        return (f"{COMPUTE}/projects/{self.state['project']}/zones/{self.state['zone']}"
                f"/instances/{self.state['vm']}")

    def grant_read(self, bucket, email):
        url = f"{STORAGE}/b/{bucket}/iam"
        # a new service account takes a few seconds to become visible
        for attempt in range(30):
            policy = self.request("GET", url)
            policy.setdefault("bindings", []).append(
                {"role": "roles/storage.objectViewer", "members": ["serviceAccount:" + email]})
            if self.request("PUT", url, allowed=(400, 409, 412), json=policy) is not None:
                return
            time.sleep(3)
        raise RuntimeError("Could not grant the VM read access to the bucket")

    def launch(self, plan, trace):
        if self.state is not None:
            raise RuntimeError("A service is already recorded in " + str(self.path))
        sid = uuid.uuid4().hex[:8]
        project, zone, name = plan["project"], plan["zone"], "sebs-sql-vm-" + sid
        email = f"{name}@{project}.iam.gserviceaccount.com"
        bucket = trace["input"]["bucket"]["bucket"]
        self.state = {"project": project, "zone": zone, "vm": name, "email": email, "bucket": bucket,
                      "machine_type": MACHINE, "token": secrets.token_urlsafe(40)}
        self.save()
        self.request("POST", f"{IAM}/projects/{project}/serviceAccounts",
                     json={"accountId": name, "serviceAccount": {"displayName": "SeBS SQL VM (read-only)"}})
        self.grant_read(bucket, email)
        metadata = {"startup-script": startup_script({"input": trace["input"]}),
                    "sebs-token": self.state["token"], "block-project-ssh-keys": "TRUE"}
        body = {
            "name": name, "machineType": f"zones/{zone}/machineTypes/{MACHINE}",
            "labels": {"sebs-experiment": "sql-vm"}, "scheduling": scheduling(),
            "disks": [{"boot": True, "autoDelete": True, "initializeParams": {
                "sourceImage": IMAGE, "diskSizeGb": "30", "diskType": f"zones/{zone}/diskTypes/pd-balanced"}}],
            "networkInterfaces": [{"subnetwork": f"regions/{plan['region']}/subnetworks/default",
                                   "accessConfigs": [{"type": "ONE_TO_ONE_NAT", "name": "External NAT"}]}],
            "serviceAccounts": [{"email": email,
                                 "scopes": ["https://www.googleapis.com/auth/devstorage.read_only"]}],
            "metadata": {"items": [{"key": key, "value": value} for key, value in metadata.items()]},
        }
        url = f"{COMPUTE}/projects/{project}/zones/{zone}/instances"
        for attempt in range(30):
            operation = self.request("POST", url, allowed=(400,) if attempt < 29 else (), json=body)
            if operation is not None:
                break
            time.sleep(5)
        self.wait(operation)
        address = self.request("GET", self.instance_url)["networkInterfaces"][0]["networkIP"]
        self.state["endpoint"] = f"http://{address}:{PORT}"
        self.save()

    def status(self):
        if self.request("GET", self.instance_url, allowed=(404,)) is None:
            return "deleted"
        output = self.request("GET", self.instance_url + "/serialPort").get("contents", "")
        if "SEBS_SQL_READY" in output:
            return "ready"
        return "failed" if "SEBS_SQL_FAILED" in output else "booting"

    def remove(self):
        self.wait(self.request("DELETE", self.instance_url, allowed=(404,)))
        url = f"{STORAGE}/b/{self.state['bucket']}/iam"
        policy = self.request("GET", url, allowed=(404,))
        if policy is not None:
            member = "serviceAccount:" + self.state["email"]
            for binding in policy.get("bindings", []):
                binding["members"] = [value for value in binding["members"] if value != member]
            policy["bindings"] = [binding for binding in policy.get("bindings", []) if binding["members"]]
            self.request("PUT", url, json=policy)
        self.request("DELETE", f"{IAM}/projects/{self.state['project']}/serviceAccounts/{self.state['email']}",
                     allowed=(404,))
        self.state.pop("token", None)
        self.save()
        self.path.rename(self.path.with_name(f"service-removed-{int(time.time())}.json"))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--state-dir", type=Path, default=STATE)
    commands = parser.add_subparsers(dest="command", required=True)
    launch = commands.add_parser("launch")
    launch.add_argument("--plan", type=Path, required=True)
    launch.add_argument("--trace", type=Path, required=True)
    commands.add_parser("status")
    commands.add_parser("remove")
    args = parser.parse_args()
    service = Service(args.state_dir)
    if args.command == "launch":
        service.launch(json.loads(args.plan.read_text()), json.loads(args.trace.read_text()))
        print("SQL VM created; it installs DuckDB on first boot. Check status before launching the driver.")
    elif args.command == "status":
        print(service.status())
    else:
        service.remove()
        print("SQL VM and its service account removed.")


if __name__ == "__main__":
    main()

"""Run the Lambda vs Athena (or EC2) comparison from an EC2 driver in the functions' region.

Each launch is one run: the VM installs the bundle, replays the workloads, uploads every
finished task to the benchmark bucket and terminates itself. It needs no SSH or SSM.
With --backends ec2,lambda a second VM runs the persistent DuckDB service; the driver
reaches it over the default security group, which admits only its own members.

    python -m evaluation.sql.athena_driver launch --run-id RUN --plan PLAN --trace TRACE \
        --athena-state STATE --ami AMI
    python -m evaluation.sql.athena_driver status --run-id RUN
    python -m evaluation.sql.athena_driver collect --run-id RUN
    python -m evaluation.sql.athena_driver terminate --run-id RUN
"""
import argparse
import copy
import io
import json
import re
import secrets
import tarfile
import uuid
from pathlib import Path

import boto3

from evaluation.sql.launch_driver import ROOT, make_bundle

STATE = ROOT / "results" / "athena-driver"
NAME = "sebs-sql-workload-driver"
PROFILE = "sebs-driver-role"
INSTANCE_TYPE = "m7i-flex.large"
WORKLOADS = {"moderate": 3, "burst": 3, "sparse": 2}
INTERVALS = {"moderate": 2, "burst": 0, "sparse": 30}
ORDER = ["q6", "q1", "q12", "q3", "q21"]
# the VM terminates after this even if the job hangs
MAX_MINUTES = 8 * 60

JOB = r'''
import json
import subprocess
import sys
import tarfile
from pathlib import Path

import boto3

region, bucket, prefix = sys.argv[1:4]
s3 = boto3.client("s3", region_name=region)
job = json.loads(s3.get_object(Bucket=bucket, Key=prefix + "job.json")["Body"].read())
Path("comparison/athena.json").write_text(json.dumps(job["athena"]))
server = job.get("server")
if server:
    import time
    import urllib.request
    plan_path = Path("comparison/private-driver.json")
    plan = json.loads(plan_path.read_text())
    plan.update(server_endpoint=server["endpoint"], service_token=server["token"])
    plan_path.write_text(json.dumps(plan))
    request = urllib.request.Request(server["endpoint"] + "/health",
                                     headers={"Authorization": "Bearer " + server["token"]})
    for attempt in range(90):
        try:
            urllib.request.urlopen(request, timeout=10).read()
            break
        except Exception:
            time.sleep(10)
    else:
        raise SystemExit("SQL server did not become healthy")
failed = []
for task in job["tasks"]:
    trace = Path("comparison/" + task["workload"] + ".json")
    trace.write_text(json.dumps(job["traces"][task["workload"]]))
    name = task["id"].replace("/", "_")
    output = Path("runs") / task["id"]
    code = subprocess.call([sys.executable, "-m", "evaluation.sql.cloud_replay",
                            "--backend", task["backend"], "--trace", str(trace),
                            "--output-dir", str(output)])
    if code:
        failed.append(task["id"])
    if output.exists():
        with tarfile.open(name + ".tgz", "w:gz") as archive:
            archive.add(str(output), arcname=task["id"])
        s3.upload_file(name + ".tgz", bucket, prefix + "results/" + name + ".tgz")
s3.put_object(Bucket=bucket, Key=prefix + "finished.json",
              Body=json.dumps({"failed": failed}).encode())
'''


def workload_trace(source, workload, count):
    """The same schedules as the AWS, Azure and GCP studies."""
    trace = copy.deepcopy(source)
    requests = [{"at": i * INTERVALS[workload], "query": ORDER[i % 5]} for i in range(count)]
    trace["requests"] = requests
    trace.setdefault("settings", {}).update(requests=copy.deepcopy(requests), **{"max-in-flight": 2})
    trace.update(validation_in_timing=False, warmup=False, automatic_retries=False)
    return trace


def make_tasks(workloads, repetitions=None, backends=("lambda", "athena")):
    backends = list(backends)
    tasks = []
    for workload in workloads:
        for repetition in range(1, (repetitions or WORKLOADS[workload]) + 1):
            offset = (repetition - 1) % len(backends)
            for backend in backends[offset:] + backends[:offset]:
                tasks.append({"id": f"{workload}/repeat-{repetition}/{backend}",
                              "backend": backend, "workload": workload})
    return tasks


def user_data(region, bucket, prefix, digest):
    return f"""#!/bin/bash
set -euo pipefail
export HOME=/root AWS_DEFAULT_REGION={region}
shutdown -h +{MAX_MINUTES}
mkdir -p /opt/sebs-driver/repo
LOG=/opt/sebs-driver/driver.log
PY=/opt/sebs-driver/venv/bin/python
exec > >(tee -a $LOG >/dev/console) 2>&1
finish() {{
  $PY -c "import boto3; boto3.client('s3').upload_file('$LOG', '{bucket}', '{prefix}driver.log')" || true
  shutdown -h now
}}
trap finish EXIT
apt-get update
apt-get install -y python3-venv python3-dev build-essential libcurl4-openssl-dev libssl-dev
python3 -m venv /opt/sebs-driver/venv
$PY -m pip install boto3
cd /opt/sebs-driver
$PY - <<'SEBS_BUNDLE'
import hashlib, tarfile
import boto3
boto3.client("s3").download_file("{bucket}", "{prefix}code.tar.gz", "code.tar.gz")
if hashlib.sha256(open("code.tar.gz", "rb").read()).hexdigest() != "{digest}":
    raise RuntimeError("Driver bundle checksum mismatch")
with tarfile.open("code.tar.gz") as bundle:
    bundle.extractall("repo", filter="data")
SEBS_BUNDLE
cd repo
$PY -m pip install -e .
cat > job.py <<'SEBS_JOB'
{JOB}
SEBS_JOB
PYTHONPATH=. $PY job.py {region} {bucket} {prefix}
"""


def server_data(region, bucket, prefix, digest, token):
    """The EC2 service as in the us-east-1 study: 2 workers, 2 threads, 1536 MB per query."""
    return f"""#!/bin/bash
set -euo pipefail
export HOME=/root AWS_DEFAULT_REGION={region}
shutdown -h +{MAX_MINUTES}
apt-get update
apt-get install -y python3-venv
python3 -m venv /opt/sebs-sql/venv
/opt/sebs-sql/venv/bin/pip install duckdb==2.0.0 boto3
mkdir -p /opt/sebs-sql/repo
cd /opt/sebs-sql
/opt/sebs-sql/venv/bin/python - <<'SEBS_BUNDLE'
import hashlib, tarfile
import boto3
boto3.client("s3").download_file("{bucket}", "{prefix}code.tar.gz", "code.tar.gz")
if hashlib.sha256(open("code.tar.gz", "rb").read()).hexdigest() != "{digest}":
    raise RuntimeError("Server bundle checksum mismatch")
with tarfile.open("code.tar.gz") as bundle:
    bundle.extractall("repo", filter="data")
SEBS_BUNDLE
chown -R ubuntu:ubuntu /opt/sebs-sql
runuser -u ubuntu -- /opt/sebs-sql/venv/bin/python -c "import duckdb; duckdb.install_extension('httpfs')"
cat > /etc/systemd/system/sebs-sql.service <<'SEBS_UNIT'
[Service]
User=ubuntu
WorkingDirectory=/opt/sebs-sql/repo
Environment=PYTHONUNBUFFERED=1 AWS_DEFAULT_REGION={region} AWS_REGION={region} SEBS_SQL_SERVICE_TOKEN={token}
ExecStart=/opt/sebs-sql/venv/bin/python -m evaluation.sql.service --manifest comparison/trace.json --region {region} --host 0.0.0.0 --port 8080 --workers 2 --threads 2 --memory-limit 1536MB
Restart=on-failure
SEBS_UNIT
systemctl daemon-reload
systemctl start sebs-sql.service
"""


def launch_request(ami, root_device, script, token, role="driver"):
    return dict(
        ImageId=ami, InstanceType=INSTANCE_TYPE, MinCount=1, MaxCount=1, ClientToken=token,
        # uses the default subnet and security group, which admit nothing from the internet
        IamInstanceProfile={"Name": PROFILE},
        InstanceInitiatedShutdownBehavior="terminate",
        MetadataOptions={"HttpTokens": "required", "HttpEndpoint": "enabled"},
        BlockDeviceMappings=[{"DeviceName": root_device, "Ebs": {
            "VolumeSize": 30, "VolumeType": "gp3", "DeleteOnTermination": True}}],
        UserData=script,
        TagSpecifications=[{"ResourceType": "instance", "Tags": [
            {"Key": "Name", "Value": NAME}, {"Key": "sebs-role", "Value": role}]}],
    )


def launch(args, folder):
    plan, trace, athena = [json.loads(path.read_text())
                           for path in (args.plan, args.trace, args.athena_state)]
    region, bucket = plan["region"], trace["input"]["bucket"]["bucket"]
    if athena["region"] != region:
        raise ValueError("Lambda and Athena are in different regions")
    folder.mkdir(parents=True, exist_ok=False)
    prefix = f"athena-driver/{args.run_id}/"
    archive = folder / "code.tar.gz"
    digest = make_bundle(archive, plan, args.trace)
    workloads = list(WORKLOADS) if args.workload == "all" else [args.workload]
    backends = args.backends.split(",")
    job = {"tasks": make_tasks(workloads, args.repetitions, backends), "athena": athena,
           "traces": {name: workload_trace(trace, name, args.count) for name in workloads}}
    state = {"region": region, "bucket": bucket, "prefix": prefix, "ami": args.ami,
             "token": str(uuid.uuid4()), "tasks": job["tasks"]}
    (folder / "driver.json").write_text(json.dumps(state, indent=2) + "\n")

    ec2 = boto3.client("ec2", region_name=region)
    image = ec2.describe_images(ImageIds=[args.ami])["Images"][0]
    if image["OwnerId"] != "099720109477":
        raise ValueError("Expected an Ubuntu image published by Canonical")
    s3 = boto3.client("s3", region_name=region)
    s3.upload_file(str(archive), bucket, prefix + "code.tar.gz")
    if "ec2" in backends:
        service_token = secrets.token_hex(32)
        request = launch_request(args.ami, image["RootDeviceName"],
                                 server_data(region, bucket, prefix, digest, service_token),
                                 state["token"] + "-server", role="server")
        server = ec2.run_instances(**request)["Instances"][0]
        state.update(server_id=server["InstanceId"], server_ip=server["PrivateIpAddress"])
        (folder / "driver.json").write_text(json.dumps(state, indent=2) + "\n")
        job["server"] = {"endpoint": f"http://{server['PrivateIpAddress']}:8080", "token": service_token}
        print("Launched server", server["InstanceId"])
    s3.put_object(Bucket=bucket, Key=prefix + "job.json", Body=json.dumps(job).encode())
    request = launch_request(args.ami, image["RootDeviceName"],
                             user_data(region, bucket, prefix, digest), state["token"])
    state["instance_id"] = ec2.run_instances(**request)["Instances"][0]["InstanceId"]
    (folder / "driver.json").write_text(json.dumps(state, indent=2) + "\n")
    print(f"Launched {state['instance_id']} for {len(job['tasks'])} tasks")


def listed(s3, state):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=state["bucket"], Prefix=state["prefix"])
    return [item["Key"] for page in pages for item in page.get("Contents", [])]


def instances(state):
    return [state[key] for key in ("instance_id", "server_id") if key in state]


def status(state):
    keys = listed(boto3.client("s3", region_name=state["region"]), state)
    reservations = boto3.client("ec2", region_name=state["region"]).describe_instances(
        InstanceIds=instances(state))["Reservations"]
    print(json.dumps({
        "instances": {i["InstanceId"]: i["State"]["Name"] for r in reservations for i in r["Instances"]},
        "tasks": len(state["tasks"]),
        "uploaded": sum(key.endswith(".tgz") for key in keys),
        "finished": state["prefix"] + "finished.json" in keys,
    }, indent=2))


def collect(state, folder):
    s3 = boto3.client("s3", region_name=state["region"])
    for key in listed(s3, state):
        name = key.rsplit("/", 1)[-1]
        if name in ("finished.json", "driver.log"):
            s3.download_file(state["bucket"], key, str(folder / name))
        elif name.endswith(".tgz"):
            data = io.BytesIO(s3.get_object(Bucket=state["bucket"], Key=key)["Body"].read())
            with tarfile.open(fileobj=data) as archive:
                archive.extractall(folder / "runs", filter="data")
    print("Results in", folder)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("launch", "status", "collect", "terminate"):
        command = commands.add_parser(name)
        command.add_argument("--run-id", required=True)
        if name == "launch":
            for option in ("--plan", "--trace", "--athena-state"):
                command.add_argument(option, type=Path, required=True)
            command.add_argument("--ami", required=True)
            command.add_argument("--workload", choices=[*WORKLOADS, "all"], default="all")
            command.add_argument("--count", type=int, choices=[10, 100], default=100)
            command.add_argument("--repetitions", type=int)
            command.add_argument("--backends", default="lambda,athena")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9-]+", args.run_id):
        parser.error("run ID may contain only lowercase letters, digits and hyphens")
    folder = STATE / args.run_id
    if args.command == "launch":
        return launch(args, folder)
    state = json.loads((folder / "driver.json").read_text())
    if args.command == "status":
        status(state)
    elif args.command == "collect":
        collect(state, folder)
    else:
        boto3.client("ec2", region_name=state["region"]).terminate_instances(
            InstanceIds=instances(state))
        print("Termination requested")


if __name__ == "__main__":
    main()

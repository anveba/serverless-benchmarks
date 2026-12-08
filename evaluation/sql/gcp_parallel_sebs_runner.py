"""On the GCP driver VM: run the native SeBS CLI once and mirror its files to Cloud Storage.

Nothing is invoked here directly and nothing is retried; a mirroring failure never stops
the experiment.

    python gcp_parallel_sebs_runner.py BUCKET PREFIX
"""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path("/opt/sebs")
OUT = ROOT / "out"
FILES = ["sql-parallel/status.json", "sql-parallel/trace.json", "sql-parallel/tasks.json",
         "sql-parallel/runs.json", "sql-parallel/invocations.json", "sql-parallel/task-journal.jsonl", "out.log"]
COMMAND = [str(ROOT / "venv/bin/sebs"), "experiment", "invoke", "sql-parallel", "--config", str(ROOT / "config.json"),
           "--attachment", str(ROOT / "attachment.json"), "--output-dir", str(OUT)]


def token():
    request = urllib.request.Request("http://metadata.google.internal/computeMetadata/v1/instance/"
                                     "service-accounts/default/token", headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)["access_token"]


def mirror(bucket, prefix, sent):
    paths = [("runner-status.json", ROOT / "runner-status.json"), ("cli.log", ROOT / "cli.log"),
             ("check.log", ROOT / "check.log"), ("freeze.txt", ROOT / "freeze.txt")]
    paths += [(name, OUT / name) for name in FILES]
    for name, path in paths:
        if not path.exists():
            continue
        body = path.read_bytes()
        if name.endswith(".jsonl"):
            # a concurrent append may be incomplete; mirror complete records only
            body = body[:body.rfind(b"\n") + 1]
        signature = hashlib.sha256(body).hexdigest()
        if sent.get(name) == signature:
            continue
        url = ("https://storage.googleapis.com/upload/storage/v1/b/" + bucket + "/o?uploadType=media&name="
               + urllib.parse.quote(prefix + "out/" + name, safe=""))
        request = urllib.request.Request(url, data=body, method="POST", headers={
            "Authorization": "Bearer " + token(), "Content-Type": "application/octet-stream"})
        urllib.request.urlopen(request, timeout=60).read()
        sent[name] = signature


def save(state):
    (ROOT / "runner-status.json").write_text(json.dumps(state, indent=2) + "\n")


def main():
    bucket, prefix = sys.argv[1], sys.argv[2]
    sent = {}
    state = {"state": "running", "command": COMMAND, "automatic_retries": False, "native_cli": True,
             "started_at": datetime.now(timezone.utc).isoformat()}
    save(state)
    with (ROOT / "cli.log").open("w") as log:
        process = subprocess.Popen(COMMAND, cwd=ROOT / "repo", stdout=log, stderr=subprocess.STDOUT)
        while process.poll() is None:
            try:
                mirror(bucket, prefix, sent)
            except Exception as error:
                state["mirror_error"] = f"{type(error).__name__}: {error}"[:300]
            time.sleep(30)
    state.update(state="complete" if process.returncode == 0 else "failed", returncode=process.returncode,
                 finished_at=datetime.now(timezone.utc).isoformat())
    save(state)
    for attempt in range(5):
        try:
            mirror(bucket, prefix, sent)
            return
        except Exception:
            time.sleep(10)


if __name__ == "__main__":
    main()

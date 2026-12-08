"""Coordinator on the GCP driver VM for the distributed SQL study.

Polls the study prefix in Cloud Storage for job settings and runs each job once: the same
fixed stage plans as `sql-parallel` (plans.py is copied from sebs/experiments/sql_parallel.py),
dispatched to the Cloud Function, to a cluster of worker VMs, or as whole queries to one
larger VM. Answers are validated after timing; nothing is retried. Standard library only.

    python3 gcp_parallel_driver.py BUCKET STUDY_PREFIX
"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from plans import parallel_query, rows_match

METADATA = "http://metadata.google.internal/computeMetadata/v1/instance/"
STORAGE = "https://storage.googleapis.com/storage/v1/b/"
UPLOAD = "https://storage.googleapis.com/upload/storage/v1/b/"


def metadata(path):
    request = urllib.request.Request(METADATA + path, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.read().decode()


def access_token():
    return json.loads(metadata("service-accounts/default/token"))["access_token"]


def gcs(method, url, data=None, content_type="application/json"):
    headers = {"Authorization": "Bearer " + access_token()}
    if data is not None:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def get_object(bucket, key):
    return gcs("GET", STORAGE + bucket + "/o/" + urllib.parse.quote(key, safe="") + "?alt=media")


def put_object(bucket, key, value):
    gcs("POST", UPLOAD + bucket + "/o?uploadType=media&name=" + urllib.parse.quote(key, safe=""),
        json.dumps(value, indent=2).encode())


def list_keys(bucket, prefix):
    keys, page = [], ""
    while True:
        url = STORAGE + bucket + "/o?prefix=" + urllib.parse.quote(prefix, safe="") + page
        data = json.loads(gcs("GET", url))
        keys += [item["name"] for item in data.get("items", [])]
        if "nextPageToken" not in data:
            return keys
        page = "&pageToken=" + urllib.parse.quote(data["nextPageToken"])


class Function:
    """Cloud Function over HTTP with the driver's identity token; one request per instance."""

    def __init__(self, settings):
        self.url, self.input, self.options = settings["function"]["url"], settings["input"], settings["options"]
        self.token, self.expires = None, 0

    def identity(self):
        if time.time() > self.expires:
            self.token = metadata("service-accounts/default/identity?audience=" + urllib.parse.quote(self.url, safe=""))
            self.expires = time.time() + 1800
        return self.token

    def call(self, task, slot):
        payload = {**self.input, **self.options, **task}
        if "stage" in task:
            payload["operation"] = "stage"
        else:
            payload["queries"] = [payload.pop("query")]
        request = urllib.request.Request(self.url, data=json.dumps(payload).encode(), headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + self.identity()})
        with urllib.request.urlopen(request, timeout=900) as response:
            body = json.load(response)
        # the SeBS GCP wrapper reports begin/end of the handler and the container's cold flag
        return body["result"], {"handler_s": float(body["end"]) - float(body["begin"]),
                                "is_cold": body.get("is_cold"), "container_id": body.get("container_id")}


class Workers:
    """Worker VMs, task i of a stage goes to node i; each node runs one task at a time."""

    def __init__(self, settings):
        self.nodes, self.secret = settings["nodes"], settings["secret"]
        # the larger VM: one node, a service per memory profile, threads chosen per query
        self.port, self.threads = None, None

    def call(self, task, slot):
        node = self.nodes[slot]
        body = {"task": task}
        if self.threads:
            body["threads"] = self.threads
        request = urllib.request.Request(f"http://{node['ip']}:{self.port or node['port']}/query",
                                         data=json.dumps(body).encode(), headers={
                                             "Content-Type": "application/json",
                                             "Authorization": "Bearer " + self.secret})
        with urllib.request.urlopen(request, timeout=900) as response:
            body = json.load(response)
        return body["result"], {"handler_s": body["handler_s"], "worker": body["worker"],
                                "first_request": body["first_request"]}


class Run:
    def __init__(self, backend, tasks_log):
        self.backend, self.tasks_log, self.stages, self.run_id = backend, tasks_log, [], None

    def stage(self, name, tasks, limit):
        begin = time.perf_counter()

        def execute(index):
            start = time.perf_counter()
            record = {"run_id": self.run_id, "stage": name, "task": index, "failure": True}
            try:
                envelope, info = self.backend.call(tasks[index], index % limit)
                record.update(info, failure=False)
                return record, envelope
            except urllib.error.HTTPError as error:
                record["error"] = f"HTTP {error.code}"
                return record, None
            except Exception as error:  # never retried
                record["error"] = type(error).__name__
                return record, None
            finally:
                record.update(client_s=time.perf_counter() - start, started_s=start - begin)
                self.tasks_log.append(record)

        with ThreadPoolExecutor(max_workers=limit) as pool:
            outcomes = list(pool.map(execute, range(len(tasks))))
        self.stages.append({"stage": name, "tasks": len(tasks), "limit": limit,
                            "wall_s": time.perf_counter() - begin})
        if any(record["failure"] for record, _ in outcomes):
            raise RuntimeError("stage failed")
        return [envelope for _, envelope in outcomes]


def run_job(bucket, prefix, settings):
    family = settings["family"]
    backend = Function(settings) if family == "function" else Workers(settings)
    tasks, runs = [], []
    status = {"state": "running", "completed": 0, "total": len(settings["cases"]), "started": time.time()}

    def save():
        for name, value in (("status.json", status), ("runs.json", runs), ("tasks.json", tasks)):
            put_object(bucket, prefix + name, value)

    save()
    try:
        for index, case in enumerate(settings["cases"]):
            run = Run(backend, tasks)
            run.run_id = f"{settings['job']}-{index:03d}"
            record = {**case, "run_id": run.run_id, "valid": False}
            runs.append(record)
            begin = time.perf_counter()
            if family == "vertical":
                backend.port, backend.threads = settings["profiles"][case["profile"]]["port"], case["threads"]
            if case["mode"] == "single":
                outputs = run.stage("single", [{"query": case["query"]}], 1)
                rows = outputs[0]["result"]["queries"][case["query"]]
            else:
                rows = parallel_query(case["query"], settings["input"]["tables"], case["workers"],
                                      settings["stage_prefix"] + "/" + run.run_id, run.stage)
            record.update(client_s=time.perf_counter() - begin, stages=run.stages, rows=rows,
                          valid=rows_match(rows, settings["expected"][case["query"]]))
            status["completed"] = index + 1
            print(case, "valid" if record["valid"] else "INVALID", f"{record['client_s']:.3f}s", flush=True)
            if not record["valid"]:
                raise RuntimeError("invalid answer")
            if index % 5 == 4:
                save()
        status["state"] = "complete"
    except Exception as error:
        status.update(state="failed", error=f"{type(error).__name__}: {error}"[:300])
    status["finished"] = time.time()
    save()
    return status


def main():
    bucket, study = sys.argv[1], sys.argv[2]
    done = set()
    while True:
        keys = list_keys(bucket, study + "jobs/")
        finished = {key.rsplit("/", 2)[-2] for key in keys if key.endswith("/status.json")}
        for key in sorted(k for k in keys if k.endswith("/settings.json")):
            job = key.rsplit("/", 2)[-2]
            if job in done or job in finished:
                continue
            done.add(job)
            settings = json.loads(get_object(bucket, key))
            print("job", job, flush=True)
            print("job", job, run_job(bucket, key.rsplit("/", 1)[0] + "/", settings), flush=True)
        if any(k.endswith("stop") for k in keys):
            return
        time.sleep(10)


if __name__ == "__main__":
    main()

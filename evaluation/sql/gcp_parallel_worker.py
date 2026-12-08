"""Stage worker on a GCP VM: runs the native 710 package, one task at a time.

The same code as the Cloud Function, called over HTTP by the driver VM. DuckDB reads
Cloud Storage with the VM service account's token instead of an HMAC key.

    python3 gcp_parallel_worker.py --root /opt/sebs --port 8081 --threads 2 --memory-limit-mb 1536
"""
import argparse
import copy
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import sys
import time
import urllib.request

METADATA = "http://metadata.google.internal/computeMetadata/v1/instance/"


def metadata(path):
    request = urllib.request.Request(METADATA + path, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=5) as response:
        return response.read().decode()


class Token:
    """Access token of the VM service account, refreshed before it expires."""

    def __init__(self):
        self.value, self.expires = None, 0

    def get(self):
        if time.time() > self.expires - 300:
            data = json.loads(metadata("service-accounts/default/token"))
            self.value, self.expires = data["access_token"], time.time() + data["expires_in"]
        return self.value


def build_event(config, task, threads, memory):
    if set(task) == {"query"}:
        request = {"queries": [task["query"]]}
    elif set(task) == {"stage", "inputs", "output"}:
        request = {"operation": "stage", **copy.deepcopy(task)}
    else:
        raise ValueError("Expected a whole query or a stage task")
    event = copy.deepcopy(config["input"])
    event.update(request, threads=threads, memory_limit_mb=memory, profile=False, access_mode="httpfs")
    return event


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def respond(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authorized(self):
        return hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + self.server.secret)

    def do_GET(self):
        if not self.authorized():
            return self.respond(401, {"error": "unauthorized"})
        self.respond(200, {"status": "ready", "worker": self.server.name, "requests": self.server.requests,
                           "threads": self.server.threads, "memory_limit_mb": self.server.memory})

    def do_POST(self):
        if not self.authorized():
            return self.respond(401, {"error": "unauthorized"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
            # the larger VMs vary DuckDB threads per query; the memory cap is fixed per service
            threads = body.get("threads", self.server.threads)
            if type(threads) is not int or not 1 <= threads <= 64:
                raise ValueError("threads")
            event = build_event(self.server.config, body["task"], threads, self.server.memory)
            self.server.native.validate_event(event)
        except (ValueError, TypeError, KeyError) as error:
            return self.respond(400, {"error": type(error).__name__})
        self.server.requests += 1
        begin = time.perf_counter()
        try:
            output = self.server.native.handler(event)
        except Exception as error:  # reported, never retried
            return self.respond(500, {"error": type(error).__name__})
        self.respond(200, {"result": output, "handler_s": time.perf_counter() - begin, "threads": threads,
                           "first_request": self.server.requests == 1, "worker": self.server.name})


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--root", required=True)
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument("--threads", type=int, required=True)
    parser.add_argument("--memory-limit-mb", type=int, required=True)
    args = parser.parse_args()
    package = args.root + "/package"
    sys.path[:0] = [package, package + "/.python_packages/lib/site-packages"]
    from function import function as native
    token = Token()
    # the function reads storage with an HMAC key from the environment; on a VM use the token
    native.storage_access = lambda: ("gs", "TYPE gcs, BEARER_TOKEN '{}'".format(token.get()))
    with open(args.root + "/config.json") as stream:
        config = json.load(stream)
    server = HTTPServer((metadata("network-interfaces/0/ip"), args.port), Handler)
    server.native, server.config, server.secret = native, config, metadata("attributes/sebs-token")
    server.name, server.requests = metadata("name"), 0
    server.threads, server.memory = args.threads, args.memory_limit_mb
    print(json.dumps({"status": "listening", "port": args.port}), flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()

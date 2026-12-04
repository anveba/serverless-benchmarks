"""GCP Cloud Functions (gen2) backend for the shared comparison runner.

The driver calls the function with an identity token of its own service account, so the
function does not need public access.
"""
import copy
import datetime
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from evaluation.sql.service import manifest_fingerprint
from sebs.faas.function import ExecutionResult

IDENTITY = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
# identity tokens are valid for one hour
TOKEN_LIFETIME = 3000


class GCPFunctionClient:
    backend = "gcp-function"
    cold_start_semantics = "SeBS execution-environment marker; retain observed cold and warm requests"

    def __init__(self, state, input_config, timeout=960):
        self.state = state
        self.input = copy.deepcopy(input_config)
        self.endpoint = state["url"]
        self.timeout = timeout
        self._token = None
        self._lock = threading.Lock()

    def token(self):
        with self._lock:
            if self._token is None or time.monotonic() - self._token[1] > TOKEN_LIFETIME:
                query = urllib.parse.urlencode({"audience": self.endpoint})
                request = urllib.request.Request(IDENTITY + "?" + query, headers={"Metadata-Flavor": "Google"})
                with urllib.request.urlopen(request, timeout=10) as response:
                    self._token = (response.read().decode(), time.monotonic())
            return self._token[0]

    def health(self):
        return {"provider": "gcp", "function": self.state["name"], "region": self.state["region"],
                "input_fingerprint": manifest_fingerprint(self.input),
                "source": "recorded SeBS deployment; not a live control-plane query"}

    def verify(self, health, trace):
        if health["input_fingerprint"] != manifest_fingerprint(trace["input"]):
            raise ValueError("Function comparison state and trace input differ")

    def invoke(self, query):
        payload = copy.deepcopy(self.input)
        payload["queries"] = [query]
        request = urllib.request.Request(
            self.endpoint, data=json.dumps(payload).encode(), method="POST",
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.token()},
        )
        begin = datetime.datetime.now()
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                body = json.load(response)
        except urllib.error.HTTPError as error:
            # a returned HTTP error is a known failure, unlike a lost response
            result = ExecutionResult.from_times(begin, datetime.datetime.now())
            result.stats.failure = True
            result.output = {"http_status": error.code, "query": query}
            error.close()
            return result
        result = ExecutionResult.from_times(begin, datetime.datetime.now())
        result.request_id = body.get("request_id")
        result.stats.cold_start = body.get("is_cold")
        handler = body["result"]
        result.output = {
            "result": handler["result"], "measurement": handler["measurement"],
            "request_id": result.request_id, "query": query,
            "provider_metrics": {"handler_s": float(body["end"]) - float(body["begin"])
                                 if body.get("begin") and body.get("end") else None},
            "execution_environment": {"container_id": body.get("container_id"),
                                      "is_cold": body.get("is_cold")},
        }
        return result

# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Subprocess driver exercising packaged AWS/GCP MCP handlers against the real MCP SDK."""

import json
import sys
import threading

JSON = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
LEGACY = dict(JSON, **{"mcp-protocol-version": "2025-06-18"})
MODERN_META = {
    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "0"},
    "io.modelcontextprotocol/clientCapabilities": {},
}


class Ctx:
    """Minimal AWS Lambda context stub."""

    def __init__(self, request_id: str):
        self.aws_request_id = request_id


class Request:
    """Minimal Flask/GCP HTTP request stub."""

    def __init__(self, body: bytes, headers: dict):
        self.body, self.headers = body, headers

    def get_data(self) -> bytes:
        return self.body

    def get_json(self):
        return json.loads(self.body)


def main() -> None:
    """Run legacy, modern, plain, and concurrent calls against the packaged handler."""
    sys.path.insert(0, sys.argv[1])
    platform = sys.argv[2]
    import handler

    def post(message, headers=JSON, request_id="r"):
        body = json.dumps(message)
        if platform == "aws":
            out = handler.handler({"body": body, "headers": headers}, Ctx(request_id))
            status, text = out["statusCode"], out["body"]
        else:
            req_headers = dict(headers, **{"Function-Execution-Id": request_id})
            text, status, _ = handler.handler(Request(body.encode(), req_headers))
            text = text.decode() if isinstance(text, bytes) else text
        return status, (json.loads(text) if text else None)

    def rpc(method, params=None, req_id=1, headers=LEGACY, request_id="r"):
        message = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            message["params"] = params
        if req_id is not None:
            message["id"] = req_id
        return post(message, headers, request_id)

    obs = {}
    _, init = rpc(
        "initialize",
        {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "0"},
        },
        headers=JSON,
    )
    obs["init_meta"] = init["result"]["_meta"]["sebs"]
    obs["versions"] = handler.sdk_bridge.versions
    obs["notification_status"] = rpc("notifications/initialized", req_id=None)[0]
    _, call = rpc("tools/call", {"name": "echo", "arguments": {"value": 7}}, req_id=2)
    obs["legacy_result"] = call["result"]["structuredContent"]
    obs["call_meta"] = call["result"]["_meta"]["sebs"]

    modern_headers = dict(JSON, **{"mcp-protocol-version": "2026-07-28"})
    _, discover = rpc(
        "server/discover",
        {"_meta": MODERN_META},
        req_id=3,
        headers=dict(modern_headers, **{"mcp-method": "server/discover"}),
    )
    obs["supported_versions"] = discover["result"].get("supportedVersions")
    _, modern = rpc(
        "tools/call",
        {"name": "echo", "arguments": {"value": 8}, "_meta": MODERN_META},
        req_id=4,
        headers=dict(modern_headers, **{"mcp-method": "tools/call", "mcp-name": "echo"}),
    )
    obs["modern_result"] = modern["result"]["structuredContent"]
    status, plain = post({"value": 9})
    obs["plain"] = [status, plain["result"]]

    results = {}

    def worker(i: int) -> None:
        _, out = rpc(
            "tools/call",
            {"name": "echo", "arguments": {"value": i, "delay": 0.2}},
            req_id=100 + i,
            request_id=f"req-{i}",
        )
        results[i] = (
            out["result"]["structuredContent"]["value"],
            out["result"]["_meta"]["sebs"]["request_id"],
        )

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    obs["concurrent"] = {str(k): v for k, v in sorted(results.items())}
    print("OBS" + json.dumps(obs))


if __name__ == "__main__":
    main()

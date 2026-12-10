# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""GCP Cloud Run Functions entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `function/mcp_sdk_bridge.py` + `function/mcp_server.py` (official MCP Python SDK)
and initializes the server at instance startup, putting `.python_packages` ahead of the
runtime's bundled packages (functions-framework ships older starlette/anyio/typing_extensions).
Non-JSON-RPC requests delegate to the generic SeBS handler (`function/sebs_handler.py`).
"""

import datetime
import json
import os
import sys

_packages = os.path.join(os.path.dirname(__file__), ".python_packages/lib/site-packages")
# Our pinned SDK dependencies must shadow functions-framework's older bundled copies.
if os.path.isdir(_packages):
    sys.path.insert(0, _packages)

from function import mcp_sdk_bridge, sebs_handler  # noqa: E402

sdk_bridge = mcp_sdk_bridge.SDKBridge("function")


def handler(req):
    income_timestamp = datetime.datetime.now().timestamp()
    method = getattr(req, "method", None) or "POST"
    body = req.get_data()
    try:
        req_json = json.loads(body)
    except ValueError:
        req_json = None
    if (
        method.upper() != "POST"
        or not isinstance(req_json, dict)
        or mcp_sdk_bridge.is_jsonrpc(req_json)
    ):
        req_id = req.headers.get("X-Cloud-Trace-Context") or req.headers.get(
            "Function-Execution-Id"
        )
        is_cold, container_id = mcp_sdk_bridge.cold_test()
        meta = {
            "income_timestamp": income_timestamp,
            "is_cold": is_cold,
            "container_id": container_id,
            "request_id": req_id,
        }
        raw_qs = getattr(req, "query_string", b"") or b""
        query_string = (
            raw_qs if isinstance(raw_qs, bytes) else str(raw_qs).encode("latin-1", "replace")
        )
        status, headers, response_body = sdk_bridge.handle(
            body, dict(req.headers), meta, method=method, query_string=query_string
        )
        return response_body, status, headers
    return sebs_handler.handler(req)

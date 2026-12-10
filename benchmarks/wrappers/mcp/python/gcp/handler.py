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
sys.path.insert(0, _packages)

from function import mcp_sdk_bridge, sebs_handler  # noqa: E402

sdk_bridge = mcp_sdk_bridge.SDKBridge("function")


def handler(req):
    income_timestamp = datetime.datetime.now().timestamp()
    body = req.get_data()
    try:
        req_json = json.loads(body)
    except ValueError:
        req_json = None
    if req_json is None or mcp_sdk_bridge.is_jsonrpc(req_json):
        req_id = req.headers.get("X-Cloud-Trace-Context") or req.headers.get("Function-Execution-Id")
        is_cold, container_id = mcp_sdk_bridge.cold_test()
        meta = {
            "income_timestamp": income_timestamp,
            "is_cold": is_cold,
            "container_id": container_id,
            "request_id": req_id,
        }
        status, headers, response_body = sdk_bridge.handle(body, dict(req.headers), meta)
        return response_body, status, headers
    return sebs_handler.handler(req)

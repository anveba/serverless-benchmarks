# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""Azure Functions entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `mcp_sdk_bridge.py` + `mcp_server.py` (official MCP Python SDK) next to this
handler and initializes the server when the worker loads the function. Non-JSON-RPC
requests delegate to the generic SeBS handler (`sebs_handler.py`).
"""

import datetime
import json

import azure.functions as func

from . import mcp_sdk_bridge, sebs_handler

sdk_bridge = mcp_sdk_bridge.SDKBridge(__package__)


def main(req: func.HttpRequest, context: func.Context) -> func.HttpResponse:
    income_timestamp = datetime.datetime.now().timestamp()
    body = req.get_body()
    try:
        req_json = json.loads(body)
    except ValueError:
        req_json = None
    if req_json is None or mcp_sdk_bridge.is_jsonrpc(req_json):
        is_cold, container_id = mcp_sdk_bridge.cold_test()
        meta = {
            "income_timestamp": income_timestamp,
            "is_cold": is_cold,
            "is_cold_worker": mcp_sdk_bridge.cold_worker_test(),
            "container_id": container_id,
            "request_id": context.invocation_id,
        }
        status, headers, response_body = sdk_bridge.handle(body, dict(req.headers), meta)
        headers["X-Sebs-Invocation-Id"] = str(context.invocation_id)
        return func.HttpResponse(response_body, status_code=status, headers=headers)
    return sebs_handler.main(req, context)

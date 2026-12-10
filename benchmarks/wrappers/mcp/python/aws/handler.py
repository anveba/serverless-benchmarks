# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""AWS Lambda entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `function/mcp_sdk_bridge.py` + `function/mcp_server.py` (official MCP Python SDK)
and initializes the server at instance startup. Non-JSON-RPC requests delegate to the
generic SeBS handler (`function/sebs_handler.py`).
"""

import base64
import datetime
import json
import os
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), ".python_packages/lib/site-packages"))

from function import mcp_sdk_bridge, sebs_handler  # noqa: E402

sdk_bridge = mcp_sdk_bridge.SDKBridge("function")


def _mcp_response(body, headers, context, income_timestamp):
    is_cold, container_id = mcp_sdk_bridge.cold_test()
    meta = {
        "income_timestamp": income_timestamp,
        "is_cold": is_cold,
        "container_id": container_id,
        "request_id": context.aws_request_id,
    }
    status, resp_headers, resp_body = sdk_bridge.handle(body, headers, meta)
    return {
        "statusCode": status,
        "headers": resp_headers,
        "body": resp_body.decode("utf-8"),
        "isBase64Encoded": False,
    }


def handler(event, context):
    income_timestamp = datetime.datetime.now().timestamp()
    if "body" in event:
        raw = event["body"] or ""
        body = base64.b64decode(raw) if event.get("isBase64Encoded") else raw.encode("utf-8")
        try:
            req_json = json.loads(body)
        except ValueError:
            req_json = None
        if req_json is None or mcp_sdk_bridge.is_jsonrpc(req_json):
            return _mcp_response(body, event.get("headers") or {}, context, income_timestamp)
        if event.get("isBase64Encoded"):
            event = {**event, "body": body.decode("utf-8"), "isBase64Encoded": False}
    elif mcp_sdk_bridge.is_jsonrpc(event):
        return _mcp_response(
            json.dumps(event).encode("utf-8"),
            {"content-type": "application/json", "accept": "application/json, text/event-stream"},
            context,
            income_timestamp,
        )
    return sebs_handler.handler(event, context)

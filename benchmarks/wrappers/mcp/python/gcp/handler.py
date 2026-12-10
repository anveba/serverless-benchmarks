# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""GCP Cloud Run Functions entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `function/mcp_sdk_bridge.py` + `function/mcp_server.py` (official MCP Python SDK)
and initializes the server at instance startup, putting `.python_packages` ahead of the
runtime's bundled packages (functions-framework ships older starlette/anyio/typing_extensions).
"""

import datetime
import io
import json
import os
import sys
import threading
import uuid

_packages = os.path.join(os.path.dirname(__file__), '.python_packages/lib/site-packages')
# Our pinned SDK dependencies must shadow functions-framework's older bundled copies.
sys.path.insert(0, _packages)

from function import mcp_sdk_bridge  # noqa: E402

sdk_bridge = mcp_sdk_bridge.SDKBridge('function')

if 'NOSQL_STORAGE_DATABASE' in os.environ:
    from function import nosql
    nosql.nosql.get_instance(os.environ['NOSQL_STORAGE_DATABASE'])


def _is_jsonrpc(message) -> bool:
    messages = message if isinstance(message, list) else [message]
    return bool(messages) and all(isinstance(m, dict) and m.get('jsonrpc') == '2.0' for m in messages)


_cold_lock = threading.Lock()


def cold_test():
    is_cold = False
    fname = os.path.join('/tmp', 'cold_run')
    with _cold_lock:
        if not os.path.exists(fname):
            is_cold = True
            container_id = str(uuid.uuid4())[0:8]
            with open(fname, 'w') as f:
                f.write(container_id)
        else:
            with open(fname, 'r') as f:
                container_id = f.read()
    return is_cold, container_id


def mcp_handler(req, body, req_id, income_timestamp):
    is_cold, container_id = cold_test()
    meta = {
        'income_timestamp': income_timestamp,
        'is_cold': is_cold,
        'container_id': container_id,
        'request_id': req_id,
    }
    status, headers, response_body = sdk_bridge.handle(body, dict(req.headers), meta)
    return response_body, status, headers


def handler(req):
    income_timestamp = datetime.datetime.now().timestamp()
    req_id = req.headers.get('X-Cloud-Trace-Context') or req.headers.get('Function-Execution-Id')

    body = req.get_data()
    try:
        req_json = json.loads(body)
    except ValueError:
        req_json = None
    if req_json is None or _is_jsonrpc(req_json):
        return mcp_handler(req, body, req_id, income_timestamp)

    # Plain SeBS invocation
    req_json['request-id'] = req_id
    req_json['income-timestamp'] = income_timestamp
    begin = datetime.datetime.now()
    from function import function
    ret = function.handler(req_json)
    end = datetime.datetime.now()

    log_data = ret
    if 'logs' in req_json:
        log_data['time'] = (end - begin) / datetime.timedelta(microseconds=1)
        results_begin = datetime.datetime.now()
        from function import storage
        storage_inst = storage.storage.get_instance()
        b = req_json.get('logs').get('bucket')
        storage_inst.upload_stream(
            b, '{}.json'.format(req_id), io.BytesIO(json.dumps(log_data).encode('utf-8'))
        )
        results_end = datetime.datetime.now()
        results_time = (results_end - results_begin) / datetime.timedelta(microseconds=1)
    else:
        results_time = 0

    is_cold, container_id = cold_test()
    cold_start_var = os.environ.get('cold_start', '')

    return json.dumps({
        'begin': begin.strftime('%s.%f'),
        'end': end.strftime('%s.%f'),
        'results_time': results_time,
        'is_cold': is_cold,
        'result': log_data,
        'request_id': req_id,
        'cold_start_var': cold_start_var,
        'container_id': container_id,
    }), 200, {'ContentType': 'application/json'}

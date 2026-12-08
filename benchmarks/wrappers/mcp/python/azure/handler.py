# Copyright 2020-2025 ETH Zurich and the SeBS authors. All rights reserved.
"""Azure Functions entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `mcp_sdk_bridge.py` + `mcp_server.py` (official MCP Python SDK) next to this
handler and initializes the server when the worker loads the function.
"""

import datetime
import io
import json
import os
import threading
import uuid

import azure.functions as func

from . import mcp_sdk_bridge

sdk_bridge = mcp_sdk_bridge.SDKBridge(__package__)

if 'NOSQL_STORAGE_DATABASE' in os.environ:
    from . import nosql
    nosql.nosql.get_instance(
        os.environ['NOSQL_STORAGE_DATABASE'],
        os.environ['NOSQL_STORAGE_URL'],
        os.environ['NOSQL_STORAGE_CREDS'],
    )

if 'STORAGE_CONNECTION_STRING' in os.environ:
    from . import storage
    client = storage.storage.get_instance(os.environ['STORAGE_CONNECTION_STRING'])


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


def cold_worker_test():
    global cold_marker
    with _cold_lock:
        try:
            _ = cold_marker
            return False
        except NameError:
            cold_marker = True
            return True


def mcp_handler(req, body, context, income_timestamp):
    is_cold, container_id = cold_test()
    meta = {
        'income_timestamp': income_timestamp,
        'is_cold': is_cold,
        'is_cold_worker': cold_worker_test(),
        'container_id': container_id,
        'request_id': context.invocation_id,
    }
    status, headers, response_body = sdk_bridge.handle(body, dict(req.headers), meta)
    headers['X-Sebs-Invocation-Id'] = str(context.invocation_id)
    return func.HttpResponse(response_body, status_code=status, headers=headers)


def main(req: func.HttpRequest, context: func.Context) -> func.HttpResponse:
    income_timestamp = datetime.datetime.now().timestamp()
    body = req.get_body()
    try:
        req_json = json.loads(body)
    except ValueError:
        req_json = None
    if req_json is None or _is_jsonrpc(req_json):
        return mcp_handler(req, body, context, income_timestamp)

    # Plain SeBS invocation
    req_json['request-id'] = context.invocation_id
    req_json['income-timestamp'] = income_timestamp
    begin = datetime.datetime.now()
    from . import function
    ret = function.handler(req_json)
    end = datetime.datetime.now()

    log_data = ret
    if 'logs' in req_json:
        log_data['time'] = (end - begin) / datetime.timedelta(microseconds=1)
        results_begin = datetime.datetime.now()
        from . import storage
        storage_inst = storage.storage.get_instance()
        b = req_json.get('logs').get('bucket')
        req_id = context.invocation_id
        storage_inst.upload_stream(
            b, '{}.json'.format(req_id), io.BytesIO(json.dumps(log_data).encode('utf-8'))
        )
        results_end = datetime.datetime.now()
        results_time = (results_end - results_begin) / datetime.timedelta(microseconds=1)
    else:
        results_time = 0

    is_cold, container_id = cold_test()
    is_cold_worker = cold_worker_test()

    return func.HttpResponse(
        json.dumps({
            'begin': begin.strftime('%s.%f'),
            'end': end.strftime('%s.%f'),
            'results_time': results_time,
            'result': log_data,
            'is_cold': is_cold,
            'is_cold_worker': is_cold_worker,
            'container_id': container_id,
            'environ_container_id': os.environ.get('CONTAINER_NAME', ''),
            'request_id': context.invocation_id,
        }),
        mimetype='application/json',
    )

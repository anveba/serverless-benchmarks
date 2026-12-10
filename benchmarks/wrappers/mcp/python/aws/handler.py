# Copyright 2020-2026 ETH Zurich and the SeBS authors. All rights reserved.
"""AWS Lambda entrypoint for SeBS MCP benchmarks (`modules: ["mcp"]`).

Packages `function/mcp_sdk_bridge.py` + `function/mcp_server.py` (official MCP Python SDK)
and initializes the server at module import (Lambda Init phase), matching real MCP servers.
Plain non-JSON-RPC invocations remain supported so `sebs benchmark invoke` works on the
same deployment.
"""

import base64
import datetime
import io
import json
import os
import sys
import uuid

# Add packaged dependencies
sys.path.append(os.path.join(os.path.dirname(__file__), '.python_packages/lib/site-packages'))

from function import mcp_sdk_bridge

sdk_bridge = mcp_sdk_bridge.SDKBridge('function')


def _is_jsonrpc(message) -> bool:
    messages = message if isinstance(message, list) else [message]
    return bool(messages) and all(isinstance(m, dict) and m.get('jsonrpc') == '2.0' for m in messages)


def cold_test():
    is_cold = False
    fname = os.path.join('/tmp', 'cold_run')
    if not os.path.exists(fname):
        is_cold = True
        container_id = str(uuid.uuid4())[0:8]
        with open(fname, 'a') as f:
            f.write(container_id)
    else:
        with open(fname, 'r') as f:
            container_id = f.read()
    return is_cold, container_id


def sdk_handler(body, headers, context, income_timestamp):
    is_cold, container_id = cold_test()
    meta = {
        'income_timestamp': income_timestamp,
        'is_cold': is_cold,
        'container_id': container_id,
        'request_id': context.aws_request_id,
    }
    status, response_headers, response_body = sdk_bridge.handle(body, headers, meta)
    return {'statusCode': status, 'headers': response_headers, 'body': response_body.decode('utf-8')}


def handler(event, context):
    income_timestamp = datetime.datetime.now().timestamp()

    # HTTP trigger (Function URL / API Gateway)
    if 'body' in event:
        raw = event['body'] or ''
        body = base64.b64decode(raw) if event.get('isBase64Encoded') else raw.encode('utf-8')
        try:
            req_json = json.loads(body)
        except ValueError:
            req_json = None
        if req_json is None or _is_jsonrpc(req_json):
            return sdk_handler(body, event.get('headers') or {}, context, income_timestamp)
        event = req_json
    elif _is_jsonrpc(event):
        return sdk_handler(
            json.dumps(event).encode('utf-8'),
            {'content-type': 'application/json', 'accept': 'application/json, text/event-stream'},
            context,
            income_timestamp,
        )

    # Plain SeBS invocation (used by `sebs benchmark invoke` and plain-vs-MCP baselines)
    req_id = context.aws_request_id
    event['request-id'] = req_id
    event['income-timestamp'] = income_timestamp
    begin = datetime.datetime.now()
    from function import function
    ret = function.handler(event)
    end = datetime.datetime.now()

    log_data = ret
    if 'logs' in event:
        log_data['time'] = (end - begin) / datetime.timedelta(microseconds=1)
        results_begin = datetime.datetime.now()
        from function import storage
        storage_inst = storage.storage.get_instance()
        b = event.get('logs').get('bucket')
        storage_inst.upload_stream(
            b, '{}.json'.format(req_id), io.BytesIO(json.dumps(log_data).encode('utf-8'))
        )
        results_end = datetime.datetime.now()
        results_time = (results_end - results_begin) / datetime.timedelta(microseconds=1)
    else:
        results_time = 0

    is_cold, container_id = cold_test()
    cold_start_var = os.environ.get('cold_start', '')

    return {
        'statusCode': 200,
        'body': json.dumps({
            'begin': begin.strftime('%s.%f'),
            'end': end.strftime('%s.%f'),
            'results_time': results_time,
            'is_cold': is_cold,
            'result': log_data,
            'request_id': context.aws_request_id,
            'cold_start_var': cold_start_var,
            'container_id': container_id,
        }),
    }

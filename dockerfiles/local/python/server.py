import datetime
import json
import os
import sys
import uuid

import bottle
from bottle import route, run, template, request, response

CODE_LOCATION='/function'
# Each container runs one server process, so its first request is a cold start
cold_start = True

@route('/alive', method='GET')
def alive():
    return {
        "result:" "ok"
    }

@route('/', method='POST')
def process_request():
    global cold_start
    is_cold, cold_start = cold_start, False
    begin = datetime.datetime.now()
    from function import function
    ret = function.handler(request.json)
    end = datetime.datetime.now()

    return {
        'begin': begin.strftime('%s.%f'),
        'end': end.strftime('%s.%f'),
        "request_id": str(uuid.uuid4()),
        "is_cold": is_cold,
        "result": ret
    }

@route('/mcp', method=['POST', 'GET', 'DELETE'])
def process_mcp_request():
    global cold_start
    income_timestamp = datetime.datetime.now().timestamp()
    if sdk_bridge is None:
        response.content_type = 'application/json'
        if sdk_bridge_error is not None:
            # The MCP server failed to start; report it instead of a bare connection error.
            response.status = 500
            return json.dumps({'error': 'MCP server failed to start', 'details': sdk_bridge_error})
        response.status = 404
        return json.dumps({'error': 'MCP is not enabled for this benchmark'})
    is_cold, cold_start = cold_start, False
    meta = {
        'income_timestamp': income_timestamp,
        'request_id': str(uuid.uuid4()),
        'is_cold': is_cold,
    }
    qs = (request.query_string or '').encode('latin-1', 'replace')
    status, headers, body = sdk_bridge.handle(
        request.body.read(), dict(request.headers), meta, method=request.method, query_string=qs
    )
    response.status = status
    for key, value in headers.items():
        response.set_header(key, value)
    return body

sys.path.append(os.path.join(CODE_LOCATION))
_packages = os.path.join(CODE_LOCATION, '.python_packages/lib/site-packages/')
if os.path.isdir(_packages):
    sys.path.insert(0, _packages)

# MCP benchmark: import its MCP server at startup, as a real MCP server does.
# SeBS waits for /alive before invoking, so this time is not in the first request's latency
# (it is on Lambda, whose init phase precedes the first request); it is reported as init_import_us.
sdk_bridge = None
sdk_bridge_error = None
if os.path.exists(os.path.join(CODE_LOCATION, 'function', 'mcp_sdk_bridge.py')):
    try:
        from function import mcp_sdk_bridge
        sdk_bridge = mcp_sdk_bridge.SDKBridge('function')
    except Exception:
        # Keep serving /alive and plain requests; /mcp returns this error.
        import traceback
        sdk_bridge_error = traceback.format_exc()
        print(sdk_bridge_error, file=sys.stderr, flush=True)

run(host='0.0.0.0', port=int(sys.argv[1]), debug=True)


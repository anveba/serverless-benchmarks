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
    # Time the function call, as the cloud wrappers do (end was taken before the call).
    end = datetime.datetime.now()

    return {
        'begin': begin.strftime('%s.%f'),
        'end': end.strftime('%s.%f'),
        "request_id": str(uuid.uuid4()),
        "is_cold": is_cold,
        "result": ret
    }

@route('/mcp', method='POST')
def process_mcp_request():
    global cold_start
    if sdk_bridge is None:
        response.status = 404
        response.content_type = 'application/json'
        return json.dumps({'error': 'MCP is not enabled for this benchmark'})
    is_cold, cold_start = cold_start, False
    meta = {'request_id': str(uuid.uuid4()), 'is_cold': is_cold}
    status, headers, body = sdk_bridge.handle(request.body.read(), dict(request.headers), meta)
    response.status = status
    for key, value in headers.items():
        response.set_header(key, value)
    return body

sys.path.append(os.path.join(CODE_LOCATION))
sys.path.append(os.path.join(CODE_LOCATION, '.python_packages/lib/site-packages/'))

# MCP benchmark (default SDK variant): import its MCP server at startup, as a real MCP server does.
# SeBS waits for /alive before invoking, so this time is not in the first request's latency
# (it is on Lambda, whose init phase precedes the first request); it is reported as init_import_us.
sdk_bridge = None
if os.path.exists(os.path.join(CODE_LOCATION, 'function', 'mcp_sdk_bridge.py')):
    from function import mcp_sdk_bridge
    sdk_bridge = mcp_sdk_bridge.SDKBridge('function')

run(host='0.0.0.0', port=int(sys.argv[1]), debug=True)


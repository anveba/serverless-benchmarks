"""One diagnostic application handler, used by Lambda and the private EC2 HTTP service."""
import json
import os
from pathlib import Path
import threading
import time
import uuid

import duckdb_overhead_runner as runner

os.environ.setdefault('SEBS_DIAGNOSTIC_EXTENSION_DIR', str(Path(__file__).with_name('duckdb_extensions')))

ENVIRONMENT_ID = uuid.uuid4().hex
LOCK = threading.Lock()
SEEN = False


def handler(event, context):
    global SEEN
    begin = time.perf_counter()
    with LOCK:
        cold = not SEEN
        SEEN = True
    if not isinstance(event, dict) or set(event) - {'query', 'profile', 'mode', 'threads'}:
        raise ValueError('Unsupported diagnostic request')
    manifest = ({} if event.get('query') in ('minimal','cpu_scan','cpu_group','expr_mod32','expr_mask31','expr_mod97','expr_mul97')
                else json.loads(Path(__file__).with_name('manifest.json').read_text()))
    output = runner.execute(event, manifest)
    output['environment'] = {'id': ENVIRONMENT_ID, 'first_request': cold}
    output['app_handler_s'] = time.perf_counter() - begin
    return output

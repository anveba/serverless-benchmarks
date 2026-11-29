"""Three-query native-package S3 diagnostic; run in an isolated existing EC2 container."""
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import sys
import time


def save(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def run(folder):
    folder = Path(folder)
    settings = json.loads((folder / 'settings.json').read_text())
    state = {'state': 'checking', 'completed': 0, 'total': 3, 'valid': 0,
             'automatic_retries': False, 'measurement_use': 'S3 request diagnostic; not performance baseline'}
    records = []
    package = folder / 'package'
    sys.path[:0] = [str(package), str(package / '.python_packages/lib/site-packages')]
    try:
        import boto3
        session = boto3.Session(region_name=settings['region'])
        credentials = session.get_credentials()
        if credentials is None: raise RuntimeError('Instance-role credentials unavailable')
        frozen = credentials.get_frozen_credentials()
        if not frozen.token: raise RuntimeError('Expected temporary role credentials')
        os.environ.update(AWS_ACCESS_KEY_ID=frozen.access_key, AWS_SECRET_ACCESS_KEY=frozen.secret_key,
                          AWS_SESSION_TOKEN=frozen.token, AWS_REGION=settings['region'],
                          AWS_LAMBDA_FUNCTION_MEMORY_SIZE=str(settings['allocation']['memory']))
        import duckdb
        if duckdb.__version__ != '2.0.0': raise ValueError('DuckDB version differs')
        from function import function as native
        if not hasattr(native.client, 'request_accounting'): raise ValueError('Uninstrumented package')
        def text(name):
            try: return Path(name).read_text().strip()
            except OSError: return None
        environment = {'python': platform.python_version(), 'duckdb': duckdb.__version__,
                       'package_sha256': settings['package_sha256'], 'allocation': settings['allocation'],
                       'cpu_max': text('/sys/fs/cgroup/cpu.max'), 'memory_max': text('/sys/fs/cgroup/memory.max')}
        save(folder / 'environment.json', environment)
        state['state'] = 'running'
        save(folder / 'status.json', state)
        for query in ['q6', 'q1', 'q12']:
            state['current'] = query
            save(folder / 'status.json', state)
            event = copy.deepcopy(settings['input'])
            event.update(queries=[query], profile=True, s3_accounting=True,
                         threads=settings['allocation']['threads'],
                         memory_limit_mb=settings['allocation']['duckdb-memory-mb'])
            begin = time.perf_counter()
            response = native.handler(event)
            record = {'query': query, 'response': response, 'diagnostic_handler_s': time.perf_counter() - begin}
            record['valid'] = rows_match(response['result']['queries'][query], settings['expected'][query])
            records.append(record)
            save(folder / 'records.json', records)
            if not record['valid']: raise ValueError('Answer mismatch; no query retried')
            if 's3_requests' not in response['measurement']['queries'][query]: raise ValueError('Missing counters')
            state['completed'] += 1
            state['valid'] += 1
            save(folder / 'status.json', state)
        state.update(state='complete', current=None)
    except BaseException as error:
        # Native DuckDB errors may contain credential-bearing CREATE SECRET text.
        state.update(state='failed', error_type=type(error).__name__,
                     error='Diagnostic stopped; no query retried; raw exception omitted')
    finally:
        save(folder / 'records.json', records)
        save(folder / 'status.json', state)
    return state


if __name__ == '__main__':
    result = run(sys.argv[1])
    print(json.dumps(result))
    raise SystemExit(0 if result['state'] == 'complete' else 1)

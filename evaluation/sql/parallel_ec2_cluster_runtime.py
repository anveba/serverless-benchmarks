"""Authenticated single-slot stage worker around the native SQL package."""
import argparse
import copy
import hashlib
from http.server import HTTPServer
import json
import os
from pathlib import Path
import sys
import time

if __package__:
    from .parallel_ec2_runtime import Handler as BaseHandler, inspect_package
else:
    from parallel_ec2_runtime import Handler as BaseHandler, inspect_package

STAGES = {
    'q1.partial': ({'lineitem'}, 'source', 'object'),
    'q6.partial': ({'lineitem'}, 'source', 'object'),
    'q1.final': ({'partials'}, 'generated', 'rows'),
    'q6.final': ({'partials'}, 'generated', 'rows'),
    'q12.partition_lineitem': ({'lineitem'}, 'source', 'partitions'),
    'q12.partition_orders': ({'orders'}, 'source', 'partitions'),
    'q12.join': ({'lineitem', 'orders'}, 'generated', 'object'),
    'q12.final': ({'partials'}, 'generated', 'rows'),
}


def validate_task(task, config):
    if not isinstance(task, dict): raise ValueError('Expected a task object')
    if set(task) == {'query'}:
        if not isinstance(task['query'], str) or task['query'] not in ('q6', 'q1', 'q12'):
            raise ValueError('Unsupported whole query')
        return {'queries': [task['query']]}
    if set(task) != {'stage', 'inputs', 'output'} or not isinstance(task['stage'], str) or task['stage'] not in STAGES:
        raise ValueError('Expected a supported native stage task')
    tables, source, output_type = STAGES[task['stage']]
    inputs, output = task['inputs'], task['output']
    if not isinstance(inputs, dict) or set(inputs) != tables:
        raise ValueError('Unexpected input tables')
    generated = config['input']['bucket']['output'] + '/' + config['stage_prefix'] + '/'
    for table, keys in inputs.items():
        if not isinstance(keys, list) or not keys or any(not isinstance(key, str) for key in keys) or len(set(keys)) != len(keys):
            raise ValueError('Expected unique input object keys')
        allowed = set(config['input']['tables'].get(table, []))
        if any((key not in allowed if source == 'source' else not key.startswith(generated)) for key in keys):
            raise ValueError('Input is outside the frozen manifest or owned stage prefix')
    if not isinstance(output, dict) or set(output) - {'type', 'prefix', 'key', 'count'} or output.get('type') != output_type:
        raise ValueError('Unexpected output type')
    if output_type != 'rows' or 'prefix' in output:
        if not isinstance(output.get('prefix'), str) or not output['prefix'].startswith(config['stage_prefix'] + '/'):
            raise ValueError('Output is outside the owned stage prefix')
    if output_type == 'partitions':
        if (output.get('key') != 'orderkey' or type(output.get('count')) is not int
                or not 1 <= output['count'] <= config['max_workers']):
            raise ValueError('Invalid partition allocation')
    return {'operation': 'stage', **copy.deepcopy(task)}


class Application:
    def __init__(self, config, native, credentials):
        self.config, self.native, self.credentials = config, native, credentials
        self.queries = 0

    def execute(self, task):
        request = validate_task(task, self.config)
        frozen = self.credentials.get_frozen_credentials()
        if not frozen.token: raise RuntimeError('Expected temporary instance-role credentials')
        os.environ.update(AWS_ACCESS_KEY_ID=frozen.access_key, AWS_SECRET_ACCESS_KEY=frozen.secret_key,
                          AWS_SESSION_TOKEN=frozen.token, AWS_REGION=self.config['region'])
        event = copy.deepcopy(self.config['input'])
        event.update(request)
        event.update(threads=self.config['settings']['threads'],
                     memory_limit_mb=self.config['settings']['duckdb-memory-mb'],
                     profile=self.config['settings']['profile'],
                     s3_accounting=self.config['settings'].get('s3-accounting', False))
        # Apply the native validation before any query, including key syntax checks.
        self.native.validate_event(event)
        self.queries += 1
        begin = time.perf_counter()
        output = self.native.handler(event)
        return {'result': output, 'app_handler_s': time.perf_counter() - begin,
                'first_request': self.queries == 1, 'worker': self.config['worker_index']}


class Handler(BaseHandler):
    def do_POST(self):
        if not self.authorized(): return self.respond(401, {'error': 'Unauthorized'})
        if self.path != '/query': return self.respond(404, {'error': 'Not found'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 131072: raise ValueError('Invalid request length')
            task = json.loads(self.rfile.read(length))
        except (ValueError, TypeError):
            return self.respond(400, {'error': 'Invalid request'})
        try:
            result = self.server.application.execute(task)
        except ValueError:
            return self.respond(400, {'error': 'Unsupported task'})
        except Exception as error:
            return self.respond(500, {'error': 'Native stage failed; not retried', 'error_type': type(error).__name__})
        return self.respond(200, result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--inspect', action='store_true')
    args = parser.parse_args()
    config = json.loads((args.root / 'config.json').read_text())
    package = args.root / 'package'
    sys.path[:0] = [str(package), str(package / '.python_packages/lib/site-packages')]
    identity = inspect_package(config, args.root)
    identity.update(worker=config['worker_index'], max_workers=config['max_workers'], stage_prefix=config['stage_prefix'],
                    config_sha256=hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',', ':')).encode()).hexdigest(),
                    runtime_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                    base_runtime_sha256=hashlib.sha256(Path(__file__).with_name('parallel_ec2_runtime.py').read_bytes()).hexdigest(),
                    profile=config['settings']['profile'], s3_accounting=config['settings'].get('s3-accounting',False))
    if args.inspect:
        print(json.dumps(identity)); return
    import boto3
    session = boto3.Session(region_name=config['region'])
    credentials = session.get_credentials()
    if credentials is None: raise RuntimeError('Instance-role credentials unavailable')
    token = session.client('secretsmanager').get_secret_value(SecretId=config['secret_id'])['SecretString']
    from function import function as native
    server = HTTPServer((config['server_ip'], 8081), Handler)
    server.application = Application(config, native, credentials)
    server.token, server.identity = token, identity
    print(json.dumps({'status': 'listening', 'worker': config['worker_index'], 'port': 8081}), flush=True)
    server.serve_forever()


if __name__ == '__main__': main()

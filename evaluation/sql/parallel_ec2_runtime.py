"""Private single-query service executing the frozen native Lambda SQL package."""
import argparse
import copy
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import platform
import sys
import time

ROOT = Path('/opt/sebs-parallel')
QUERIES = {'q1', 'q6', 'q12'}


def load_config(root=ROOT):
    return json.loads((root / 'config.json').read_text())


def inspect_package(config, root=ROOT):
    package = root / 'package'
    for name, expected in config['package_members'].items():
        if hashlib.sha256((package / name).read_bytes()).hexdigest() != expected:
            raise ValueError('Extracted package member differs: ' + name)
    import duckdb
    if duckdb.__version__ != '2.0.0':
        raise ValueError('Expected DuckDB 2.0.0')
    def text(path):
        try:
            return Path(path).read_text().strip()
        except OSError:
            return None
    return {'package_sha256': config['package_sha256'],
            'package_members_match': True, 'input_identity': config['input_identity'],
            'python': platform.python_version(), 'duckdb': duckdb.__version__,
            'threads': config['settings']['threads'],
            'duckdb_memory_mb': config['settings']['duckdb-memory-mb'],
            'cpu_max': text('/sys/fs/cgroup/cpu.max'),
            'memory_max': text('/sys/fs/cgroup/memory.max'),
            'platform': platform.machine(), 'pid': os.getpid(),
            'benchmark_queries_submitted': 0}


class Application:
    def __init__(self, config, native, credentials):
        self.config, self.native, self.credentials = config, native, credentials
        self.queries = 0

    def execute(self, payload):
        if (not isinstance(payload, dict) or set(payload) != {'query'} or
                not isinstance(payload['query'], str) or payload['query'] not in QUERIES):
            raise ValueError('Expected exactly one supported query ID')
        # The HTTP server is serial. These process environment values cannot race
        # with another request. The original session retains refreshable IMDS credentials.
        credentials = self.credentials.get_frozen_credentials()
        if not credentials.token:
            raise RuntimeError('Expected temporary EC2 instance-role credentials')
        os.environ.update(AWS_ACCESS_KEY_ID=credentials.access_key,
                          AWS_SECRET_ACCESS_KEY=credentials.secret_key,
                          AWS_SESSION_TOKEN=credentials.token,
                          AWS_REGION=self.config['region'])
        event = copy.deepcopy(self.config['input'])
        event.update(queries=[payload['query']], threads=self.config['settings']['threads'],
                     memory_limit_mb=self.config['settings']['duckdb-memory-mb'],
                     profile=self.config['settings']['profile'])
        self.queries += 1
        started = time.perf_counter()
        output = self.native.handler(event)
        return {'result': output, 'app_handler_s': time.perf_counter() - started,
                'query': payload['query'], 'first_request': self.queries == 1}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def authorized(self):
        return hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + self.server.token)

    def do_GET(self):
        if not self.authorized():
            return self.respond(401, {'error': 'Unauthorized'})
        if self.path != '/health':
            return self.respond(404, {'error': 'Not found'})
        self.respond(200, {**self.server.identity,
                          'benchmark_queries_submitted': self.server.application.queries,
                          'status': 'ready'})

    def do_POST(self):
        if not self.authorized():
            return self.respond(401, {'error': 'Unauthorized'})
        if self.path != '/query':
            return self.respond(404, {'error': 'Not found'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 1024:
                raise ValueError('Invalid request length')
            payload = json.loads(self.rfile.read(length))
        except (ValueError, TypeError):
            return self.respond(400, {'error': 'Invalid request'})
        try:
            body = self.server.application.execute(payload)
        except ValueError:
            return self.respond(400, {'error': 'Unsupported query request'})
        except Exception as error:
            # DuckDB errors can contain CREATE SECRET text. Never log or return it.
            return self.respond(500, {'error': 'Query failed; not retried',
                                      'error_type': type(error).__name__})
        self.respond(200, body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inspect', action='store_true')
    args = parser.parse_args()
    config = load_config()
    package = ROOT / 'package'
    sys.path[:0] = [str(package), str(package / '.python_packages/lib/site-packages')]
    identity = inspect_package(config)
    if args.inspect:
        print(json.dumps(identity))
        return
    import boto3
    session = boto3.Session(region_name=config['region'])
    credentials = session.get_credentials()  # Resolve IMDS before setting any environment credentials.
    if credentials is None:
        raise RuntimeError('EC2 role credentials unavailable')
    token = session.client('secretsmanager').get_secret_value(
        SecretId=config['secret_id'])['SecretString']
    from function import function as native
    server = HTTPServer((config['server_ip'], 8080), Handler)
    server.application = Application(config, native, credentials)
    server.token, server.identity = token, identity
    print(json.dumps({'status': 'listening', 'address': config['server_ip'], 'port': 8080}), flush=True)
    server.serve_forever()


if __name__ == '__main__':
    main()

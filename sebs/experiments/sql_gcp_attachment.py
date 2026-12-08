"""Frozen GCP attachment for the native SqlParallel experiment.

Uses the SeBS GCP HTTPTrigger and Result, like the Azure attachment; nothing is deployed
or uploaded here. Live checks read the function's Cloud Run service and the input objects with the caller's
Google credentials (the driver VM's service account).
"""
import copy
import hashlib
import json
from pathlib import Path
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

from sebs.gcp.function import GCPFunction
from sebs.gcp.triggers import HTTPTrigger
from sebs.utils import LoggingHandlers


class GCPReadClient:
    def __init__(self):
        import google.auth
        from google.auth.transport.requests import Request as AuthRequest
        self.credentials, _ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
        self.refresh = lambda: self.credentials.refresh(AuthRequest())

    def get(self, url):
        if not self.credentials.valid:
            self.refresh()
        request = Request(url, headers={'Authorization': 'Bearer ' + self.credentials.token})
        with urlopen(request, timeout=30) as response:
            return json.load(response)

    def function(self, name):
        return self.get('https://run.googleapis.com/v2/' + name)

    def head(self, bucket, key):
        return self.get('https://storage.googleapis.com/storage/v1/b/' + bucket + '/o/' + quote(key, safe=''))


def bind(experiment, data, output_dir, client=None, check_only=False):
    from sebs.experiments.sql_attachment import FrozenSqlBenchmark, SnapshotConfig
    from sebs.experiments.sql_parallel import validate_settings
    data = copy.deepcopy(data)
    settings = validate_settings(experiment.config.experiment_settings('sql-parallel'))
    directory = Path(output_dir) / 'sql-parallel'
    if not check_only and directory.exists() and any(directory.iterdir()):
        raise ValueError('Use a fresh output directory')
    if experiment.config.update_code or experiment.config.update_storage:
        raise ValueError('Attachment forbids code/storage updates')
    if data.get('schema_version') != 1 or data.get('provider') != 'gcp':
        raise ValueError('Expected a frozen GCP attachment v1')
    snapshot = data['deployment']
    if snapshot != {'name': 'gcp', 'region': data['region'], 'credentials': {'project_id': data['project']}}:
        raise ValueError('GCP snapshot differs or contains credentials')
    if (experiment.config.serialize()['architecture'] != 'x64' or settings['access-mode'] != 'httpfs'
            or settings['memory'] != data['memory_mib'] or settings['threads'] != 2
            or settings['duckdb-memory-mb'] != 1536):
        raise ValueError('Frozen GCP function allocation differs')
    if hashlib.sha256(json.dumps(data['input'], sort_keys=True).encode()).hexdigest() != data['input_identity']:
        raise ValueError('Frozen input identity differs')
    if any(q not in data['expected'] for q in settings['queries']):
        raise ValueError('Missing frozen reference answers')
    endpoint = urlsplit(data['endpoint'])
    if endpoint.scheme != 'https' or endpoint.query or endpoint.fragment or endpoint.username:
        raise ValueError('Expected an HTTPS endpoint without credentials')
    client = client or GCPReadClient()
    # SeBS deploys gen2 functions as Cloud Run services
    live = client.function(data['function_id'])
    container = live['template']['containers'][0]
    limits = container['resources']['limits']
    scaling = live['template'].get('scaling', {})
    # one request per instance, enough instances for the largest stage, no warm pool, all traffic on one revision
    if (live.get('terminalCondition', {}).get('state') != 'CONDITION_SUCCEEDED' or live['uri'] != data['endpoint']
            or not live.get('buildConfig', {}).get('baseImage', '').endswith('/python312')
            or limits.get('memory') != f"{data['memory_mib']}Mi" or limits.get('cpu') != str(data['vcpus'])
            or live['template'].get('maxInstanceRequestConcurrency', 80) != 1
            or scaling.get('minInstanceCount', 0) != 0
            or scaling.get('maxInstanceCount', 100) < max(settings['workers'])
            or live['latestReadyRevision'] != data['revision']
            or [t.get('percent') for t in live.get('traffic', [])] != [100]):
        raise ValueError('Live GCP function, revision or allocation differs')
    for item in data['input_objects']:
        head = client.head(data['input']['bucket']['bucket'], item['key'])
        if int(head['size']) != item['bytes'] or head['md5Hash'] != item['md5'] or head['generation'] != item['generation']:
            raise ValueError('Frozen GCP input object changed')
    function = GCPFunction.deserialize(data['function'])
    deployed = function.deployment_config
    if (function.benchmark != '710.sql-query' or function.config.memory != data['memory_mib']
            or str(function.config.runtime.version) != '3.12' or function.deployment_type != 'function-gen2'
            or deployed.vcpus != data['vcpus'] or deployed.gcp_concurrency != 1):
        raise ValueError('Native function metadata differs')
    triggers = [t for t in function.triggers_all() if isinstance(t, HTTPTrigger)]
    if len(triggers) != 1 or triggers[0].url != data['endpoint']:
        raise ValueError('Expected one HTTP trigger at the frozen endpoint')
    trigger = triggers[0]
    handlers = LoggingHandlers(filename=str(Path(output_dir) / 'out.log'))
    trigger.logging_handlers = handlers
    experiment.logging_handlers = handlers
    experiment._settings = settings
    experiment._input = copy.deepcopy(data['input'])
    experiment._input['queries'] = settings['queries']
    experiment._function = function
    experiment._trigger = trigger
    experiment._deployment = type('GCPInvocationContext', (), {'config': SnapshotConfig(snapshot)})()
    experiment._benchmark = FrozenSqlBenchmark(data['expected'])
    experiment._storage = None
    experiment._out = directory
    if not check_only:
        directory.mkdir(parents=True, exist_ok=True)
    return {'status': 'ATTACHMENT_READY', 'provider': 'gcp', 'function': function.name,
            'revision': data['revision'], 'input_objects': len(data['input_objects']),
            'workers': settings['workers'], 'benchmark_queries_submitted': 0,
            'native_experiment': type(experiment).__name__, 'native_trigger': type(trigger).__name__}

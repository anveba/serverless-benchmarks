"""Native GCP attachment checks use read-only metadata and frozen inputs."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from sebs.experiments.config import Config
from sebs.experiments.sql_parallel import SqlParallel
from sebs.experiments.sql_gcp_attachment import bind
from sebs.gcp.triggers import HTTPTrigger

URL = 'https://function-abc-ew.a.run.app'
NAME = 'projects/project/locations/europe-west1/services/function'
REVISION = NAME + '/revisions/function-00001-abc'


def fixture():
    settings = {'queries': ['q6'], 'workers': [1, 2, 4, 8, 16, 32], 'memory': 3008, 'threads': 2,
                'duckdb-memory-mb': 1536, 'access-mode': 'httpfs'}
    raw = json.loads((Path(__file__).resolve().parents[1] / 'configs/sql-parallel-aws.example.json').read_text())['experiments']
    raw.update(update_code=False, update_storage=False)
    raw['sql-parallel'] = settings
    config = Config.deserialize(raw)
    inputs = {'bucket': {'bucket': 'sebs-benchmarks-x', 'input': 'in', 'output': 'out'},
              'tables': {'lineitem': ['in/lineitem.parquet']}, 'scale_factor': 10, 'access_mode': 'httpfs'}
    function = {'name': 'function', 'benchmark': '710.sql-query', 'hash': 'codehash', 'bucket': 'sebs-deployment-x',
                'config': {'architecture': 'x64', 'memory': 3008, 'timeout': 300,
                           'runtime': {'language': 'python', 'language-variant': 'default', 'version': '3.12'}},
                'container-uri': None, 'deployment_type': 'function-gen2',
                'deployment_config': {'vcpus': 2, 'gcp-concurrency': 1, 'worker-concurrency': 1, 'worker-threads': 8,
                                      'min-instances': 0, 'max-instances': 33, 'cpu-boost': False, 'cpu-throttle': True},
                'triggers': [{'type': 'HTTP', 'url': URL}]}
    data = {'schema_version': 1, 'provider': 'gcp', 'project': 'project', 'region': 'europe-west1',
            'deployment': {'name': 'gcp', 'region': 'europe-west1', 'credentials': {'project_id': 'project'}},
            'function_id': NAME, 'function': function, 'revision': REVISION, 'endpoint': URL,
            'memory_mib': 3008, 'vcpus': 2, 'input': inputs,
            'input_identity': hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest(),
            'input_objects': [{'key': 'in/lineitem.parquet', 'bytes': 1, 'md5': 'md5', 'generation': '7'}],
            'expected': {'q6': [[42]]}}
    live = {'uri': URL, 'terminalCondition': {'state': 'CONDITION_SUCCEEDED'}, 'latestReadyRevision': REVISION,
            'buildConfig': {'baseImage': 'europe-west1-docker.pkg.dev/serverless-runtimes/google-22-full/runtimes/python312'},
            'traffic': [{'type': 'TRAFFIC_TARGET_ALLOCATION_TYPE_LATEST', 'percent': 100}],
            'template': {'maxInstanceRequestConcurrency': 1, 'scaling': {'maxInstanceCount': 33},
                         'containers': [{'resources': {'limits': {'cpu': '2', 'memory': '3008Mi'}}}]}}
    client = Mock()
    client.function.side_effect = lambda name: copy.deepcopy(live)
    client.head.return_value = {'size': '1', 'md5Hash': 'md5', 'generation': '7'}
    return config, data, live, client


class GCPAttachmentTests(unittest.TestCase):
    def test_native_http_trigger_and_zero_queries(self):
        config, data, live, client = fixture()
        experiment = SqlParallel(config)
        with tempfile.TemporaryDirectory() as folder:
            result = bind(experiment, data, folder, client, check_only=True)
            self.assertEqual(result['status'], 'ATTACHMENT_READY')
            self.assertIsInstance(experiment._trigger, HTTPTrigger)
            self.assertEqual(experiment._trigger.url, URL)
            self.assertFalse((Path(folder) / 'sql-parallel').exists())
            self.assertEqual(result['benchmark_queries_submitted'], 0)
        self.assertEqual({c[0] for c in client.mock_calls}, {'function', 'head'})

    def test_changed_function_or_input_is_rejected(self):
        for condition in ('memory', 'cpu', 'concurrency', 'instances', 'revision', 'input'):
            config, data, live, client = fixture()
            template = live['template']
            limits = template['containers'][0]['resources']['limits']
            if condition == 'memory': limits['memory'] = '2048Mi'
            if condition == 'cpu': limits['cpu'] = '1'
            if condition == 'concurrency': template['maxInstanceRequestConcurrency'] = 8
            if condition == 'instances': template['scaling']['maxInstanceCount'] = 16
            if condition == 'revision': live['latestReadyRevision'] = NAME + '/revisions/function-00002-def'
            if condition == 'input': client.head.return_value['generation'] = '8'
            with tempfile.TemporaryDirectory() as folder, self.subTest(condition=condition), self.assertRaises(ValueError):
                bind(SqlParallel(config), data, folder, client, True)

    def test_credentials_or_bad_endpoint_rejected_before_live_metadata(self):
        for change in ('credentials', 'endpoint', 'identity'):
            config, data, live, client = fixture()
            if change == 'credentials': data['deployment']['credentials']['private_key'] = 'never serialize'
            if change == 'endpoint': data['endpoint'] = 'http://function-abc-ew.a.run.app'
            if change == 'identity': data['input']['scale_factor'] = 1
            with tempfile.TemporaryDirectory() as folder, self.assertRaises(ValueError):
                bind(SqlParallel(config), data, folder, client, True)
            client.function.assert_not_called()


if __name__ == '__main__':
    unittest.main()

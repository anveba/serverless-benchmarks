"""Offline EC2 diagnostic controls; no AWS or Docker calls."""
import json
import os
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
import duckdb  # Keep extension modules loaded across sys.modules isolation.
import base64
import hashlib
from zipfile import ZipFile
from unittest.mock import Mock, patch

from evaluation.sql import parallel_ec2_s3 as host
from evaluation.sql import parallel_ec2_s3_worker as worker
from evaluation.sql.parallel_ec2_replay_worker import rows_match


class EC2S3Tests(unittest.TestCase):
    def test_remote_compiles_and_duplicate_start_submits_nothing(self):
        compile('REQUEST={}\n' + host.REMOTE, 'remote', 'exec')
        with tempfile.TemporaryDirectory() as folder:
            client = Mock()
            with patch.object(host, 'context', return_value=(Path(folder), {}, client, Path(folder))):
                host.start(Path(folder), 'run', Path('/unused'), Path('/unused'))
            client.assert_not_called()

    def test_tracked_running_job_prevents_submission(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            p = root / 'native-sebs/runs/run'; p.mkdir(parents=True)
            (p/'job.json').write_text(json.dumps({'bucket':'bucket','report_prefix':'reports/run/'}))
            s3 = Mock()
            s3.get_object.return_value = {'Body': SimpleNamespace(read=lambda: b'{"state":"running"}')}
            with self.assertRaises(ValueError): host.require_idle(root, lambda name: s3)
            self.assertEqual(s3.get_object.call_args.kwargs['Key'], 'reports/run/driver-status.json')

    def test_stages_only_to_existing_server_and_never_invokes_lambda(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            archive = root/'cache/710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
            archive.parent.mkdir(parents=True)
            with ZipFile(archive,'w') as bundle:
                bundle.writestr('function/function.py','s3_requests')
                bundle.writestr('function/storage.py','request_accounting')
            sha = base64.b64encode(hashlib.sha256(archive.read_bytes()).digest()).decode()
            allocation = {'memory':3008,'threads':2,'duckdb-memory-mb':1536}
            inputs = {'bucket':{},'tables':{},'scale_factor':10,'access_mode':'httpfs'}
            plan = {'region':'us-east-1','function':'function','settings':allocation,'input':inputs,
                    'input_objects':[],'container_image':'pinned-image','artifact_bucket':'owned',
                    'resources':{'Server':'existing-server'}}
            diagnostic = root/'diagnostic';diagnostic.mkdir()
            (diagnostic/'trace.json').write_text(json.dumps({'input':inputs,
                'settings':{**allocation,'s3-accounting':True}}))
            (diagnostic/'status.json').write_text('{"state":"complete"}')
            clients = {name:Mock() for name in ['lambda','s3','ssm']}
            clients['lambda'].get_function_configuration.return_value = {'CodeSha256':sha,'MemorySize':3008}
            clients['ssm'].send_command.return_value = {'Command':{'CommandId':'fixture'}}
            job = root/'ec2-s3/run'
            with patch.object(host,'context',return_value=(root,plan,clients.__getitem__,job)),                  patch.object(host,'require_idle'),                  patch.object(host,'expected_answers',return_value=({'q6':[[42]],'q1':[[42]],'q12':[[42]]},[])):
                host.start(root,'run',root/'cache',diagnostic)
            clients['lambda'].invoke.assert_not_called()
            self.assertEqual(clients['ssm'].send_command.call_args.kwargs['InstanceIds'], ['existing-server'])
            self.assertEqual(clients['s3'].put_object.call_count,3)
            self.assertEqual(json.loads((job/'submission.json').read_text())['state'],'submitted')
            self.assertEqual(json.loads((job/'settings.json').read_text())['allocation'],allocation)

    def run_worker(self, directory, fail=False):
        settings = {'region':'us-east-1','package_sha256':'sha','input':{'bucket':{},'tables':{}},
                    'allocation':{'memory':3008,'threads':2,'duckdb-memory-mb':1536},
                    'expected':{q:[[42]] for q in ['q6','q1','q12']}}
        (directory/'settings.json').write_text(json.dumps(settings))
        def query(event):
            self.assertTrue(event['profile']); self.assertTrue(event['s3_accounting'])
            self.assertEqual(event['memory_limit_mb'],1536)
            if fail: raise RuntimeError('CREATE SECRET KEY_ID fixture-access SECRET fixture-secret')
            return {'result':{'queries':{event['queries'][0]:[[42]]}},
                    'measurement':{'queries':{event['queries'][0]:{'s3_requests':{}}}}}
        native = SimpleNamespace(client=SimpleNamespace(request_accounting=lambda: None), handler=Mock(side_effect=query))
        package = ModuleType('function'); package.function = native
        frozen = SimpleNamespace(access_key='fixture-access', secret_key='fixture-secret', token='fixture-token')
        session = Mock(); session.get_credentials.return_value.get_frozen_credentials.return_value = frozen
        with patch.dict(sys.modules, {'function':package}), patch.object(sys,'path',sys.path[:]), \
             patch.dict(os.environ, {}), patch('boto3.Session', return_value=session), \
             patch.object(worker,'rows_match',rows_match,create=True):
            state = worker.run(directory)
        return state, native

    def test_three_native_queries_and_no_secret_in_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            state, native = self.run_worker(root)
            self.assertEqual(state['state'],'complete')
            self.assertEqual(state['valid'],3)
            self.assertEqual(native.handler.call_count,3)
            self.assertEqual([c.args[0]['queries'] for c in native.handler.call_args_list], [['q6'],['q1'],['q12']])
            text = ''.join(p.read_text() for p in root.glob('*.json'))
            for secret in ['fixture-access','fixture-secret','fixture-token']:
                self.assertNotIn(secret,text)

    def test_native_failure_stops_and_is_redacted(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            state, native = self.run_worker(root,fail=True)
            self.assertEqual(state['state'],'failed')
            self.assertEqual(native.handler.call_count,1)
            self.assertEqual(state['completed'],0)
            self.assertNotIn('fixture-secret', (root/'status.json').read_text())


if __name__ == '__main__': unittest.main()

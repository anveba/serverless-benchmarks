"""All vertical timings use one cloud driver, fixed budgets and no query retries."""
import contextlib
import io
import json
from pathlib import Path
import tempfile
from types import ModuleType
import unittest
from unittest.mock import Mock,patch
import urllib.error
import boto3
from evaluation.sql import parallel_ec2_vertical_run as host
from evaluation.sql import parallel_ec2_vertical_worker as worker
from evaluation.sql.parallel_ec2_vertical import profiles
from evaluation.sql.parallel_ec2_replay_worker import rows_match


class FakeWorker:
    def __init__(self,settings,fail=False):self.settings=settings;self.count=0;self.fail=fail
    def open(self,request,timeout=None):
        assert request.get_header('Authorization')=='Bearer token'
        if request.full_url.endswith('/health'):
            body={**self.settings['health'],'status':'ready','benchmark_queries_submitted':self.count}
        else:
            self.count+=1
            if self.fail:raise urllib.error.HTTPError(request.full_url,500,'failed',{},None)
            case=json.loads(request.data)
            profile=next(p for p in self.settings['profiles'] if p['name']==case['profile'])
            body={'query':case['query'],'profile':profile,'first_request':self.count==1,'app_handler_s':.001,
                  'result':{'result':{'queries':{case['query']:[[42]]}},'measurement':{}}}
        return io.BytesIO(json.dumps(body).encode())


class VerticalRunTests(unittest.TestCase):
    def profiles(self):return profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2})

    def test_forty_five_cases_isolate_memory_and_threads(self):
        batches=host.batches(self.profiles(),3)
        self.assertEqual([len(b['cases']) for b in batches],[9,36])
        cases=[c for b in batches for c in b['cases']]
        self.assertEqual(len(cases),45)
        self.assertTrue(all(sum(c['query']==q and c['profile']==p for c in cases)==3
                            for p in self.profiles() for q in ('q6','q1','q12')))
        with self.assertRaises(ValueError):host.batches(self.profiles(),0)
        compile(host.ACTIVATE,'activation','exec')
        self.assertNotIn('native.handler(',host.ACTIVATE)
        self.assertIn("marker.open('x')",host.ACTIVATE)

    def run_fixture(self,root,fail=False):
        profiles=self.profiles()
        settings={'region':'us-east-1','bucket':'artifacts','report_prefix':'reports/',
                  'secret_id':'secret','server_ip':'10.0.0.1','health':{'package_sha256':'frozen'},
                  'profiles':profiles,'input_objects':[],
                  'cases':host.batches(profiles,3)[1]['cases'],'expected':{q:[[42]] for q in ('q6','q1','q12')}}
        (root/'settings.json').write_text(json.dumps(settings))
        fake=FakeWorker(settings,fail);s3,secrets=Mock(),Mock()
        secrets.get_secret_value.return_value={'SecretString':'token'}
        validation=ModuleType('validation');validation.rows_match=rows_match
        with patch.dict('sys.modules',{'validation':validation}), \
             patch.object(boto3,'client',side_effect=lambda name,**kw:{'s3':s3,'secretsmanager':secrets}[name]), \
             patch.object(worker.urllib.request,'build_opener',return_value=fake),contextlib.redirect_stdout(io.StringIO()):
            state=worker.run(root)
        return state,fake

    def test_full_aggregate_batch_and_counter_reconciliation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);state,fake=self.run_fixture(root)
            self.assertEqual(state['state'],'complete');self.assertEqual(state['valid'],36)
            self.assertEqual(fake.count,36)
            records=json.loads((root/'runs.json').read_text())
            self.assertTrue(all(r['valid'] and not r['failure'] for r in records))
            self.assertEqual(sum(r['first_request'] for r in records),1)
            self.assertEqual(json.loads((root/'environment.json').read_text())['after']['benchmark_queries_submitted'],36)

    def test_http_failure_stops_after_one_attempt(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);state,fake=self.run_fixture(root,True)
            self.assertEqual(state['state'],'failed');self.assertEqual(fake.count,1)
            records=json.loads((root/'runs.json').read_text())
            self.assertEqual(len(records),1);self.assertEqual(records[0]['http_status'],500)
            self.assertNotIn('token',json.dumps(records))

    def test_ambiguous_submission_is_recorded_before_error(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'command';ssm=Mock();ssm.send_command.side_effect=TimeoutError('unknown')
            with self.assertRaises(TimeoutError):host.submit(root,'driver','pass',ssm)
            self.assertEqual(json.loads((root/'submission.json').read_text())['state'],'submitting')
            with self.assertRaises(FileExistsError):host.submit(root,'driver','pass',ssm)
            ssm.send_command.assert_called_once()


if __name__=='__main__':unittest.main()

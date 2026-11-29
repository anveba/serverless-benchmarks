"""Offline paired replay tests; no AWS or real HTTP/SQL requests."""
import base64
import io
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import urllib.error

from evaluation.sql import parallel_ec2_replay as host
from evaluation.sql import parallel_ec2_replay_worker as worker
from evaluation.sql.parallel_ec2_replay_worker import parse_report, request, rows_match, schedule, health


class ReplayTests(unittest.TestCase):
    def config(self):
        return {'input':{'queries':['q1'],'tables':{'lineitem':['file']}},
                'settings':{'threads':2,'duckdb-memory-mb':1536,'profile':False},
                'server_ip':'10.0.0.1','function':'native-function',
                'package_sha256':'package','input_identity':'input'}

    def envelope(self):
        return {'result':{'queries':{'q6':[[42]]}},'measurement':{'queries':{'q6':{'query_time':1}}}}

    def meter(self):
        return base64.b64encode(b'REPORT RequestId: request Duration: 100.25 ms Billed Duration: 1993 ms Memory Size: 3008 MB Max Memory Used: 200 MB Init Duration: 80.3 ms\n').decode()

    def test_balanced_whole_query_schedule_and_no_extra_warmups(self):
        cases=schedule(3)
        self.assertEqual(len(cases),18)
        for query in ['q6','q1','q12']:
            for backend in ['lambda','ec2']:
                self.assertEqual(sum(c['query']==query and c['backend']==backend for c in cases),3)
        self.assertEqual([c['backend'] for c in cases[:2]],['ec2','lambda'])
        self.assertEqual(cases[6]['backend'],'lambda')
        for value in [True,0,11]:
            with self.assertRaises(ValueError):schedule(value)

    def test_report_uses_billed_ms_without_adding_initialization_twice(self):
        meter=parse_report(self.meter())
        self.assertTrue(meter['available'])
        self.assertAlmostEqual(meter['gb_seconds'],3008/1024*1.993)
        self.assertEqual(meter['init_ms'],80.3)
        self.assertEqual(meter['request_id'],'request')
        self.assertFalse(parse_report('')['available'])

    def test_lambda_payload_and_shape_match_native_query_envelope(self):
        body={'result':self.envelope(),'is_cold':True,'request_id':'request','container_id':'env'}
        raw=json.dumps({'statusCode':200,'body':json.dumps(body)}).encode()
        lam=Mock()
        lam.invoke.return_value={'StatusCode':200,'Payload':io.BytesIO(raw),'LogResult':self.meter()}
        config=self.config()
        record=request({'query':'q6','backend':'lambda'},config,lam,Mock(),'token')
        self.assertFalse(record['failure'])
        self.assertEqual(record['rows'],[[42]])
        self.assertTrue(record['cold_start'])
        sent=json.loads(lam.invoke.call_args.kwargs['Payload'])
        self.assertEqual(sent['queries'],['q6'])
        self.assertEqual(sent['threads'],2)
        self.assertEqual(config['input']['queries'],['q1'])
        lam.invoke.assert_called_once()

    def test_ec2_uses_same_query_and_returns_native_measurements(self):
        opener=Mock()
        opener.open.return_value=io.BytesIO(json.dumps({'result':self.envelope(),
            'first_request':False,'app_handler_s':.1}).encode())
        lam=Mock()
        record=request({'query':'q6','backend':'ec2'},self.config(),lam,opener,'token')
        self.assertFalse(record['failure'])
        self.assertEqual(record['rows'],[[42]])
        self.assertEqual(json.loads(opener.open.call_args.args[0].data),{'query':'q6'})
        self.assertFalse(record['first_request'])
        lam.invoke.assert_not_called()

    def test_failure_retains_usage_but_omits_secret_payload_and_never_retries(self):
        lam=Mock()
        lam.invoke.return_value={'StatusCode':200,'FunctionError':'Unhandled',
            'Payload':io.BytesIO(b'{"errorMessage":"SECRET"}'),'LogResult':self.meter()}
        result=request({'query':'q6','backend':'lambda'},self.config(),lam,Mock(),'token')
        self.assertTrue(result['failure'])
        self.assertTrue(result['provider_metrics']['available'])
        self.assertNotIn('SECRET',str(result))
        lam.invoke.assert_called_once()
        lam.invoke.side_effect=TimeoutError('transport')
        result=request({'query':'q6','backend':'lambda'},self.config(),lam,Mock(),'token')
        self.assertEqual(result['outcome'],'unknown')
        self.assertEqual(lam.invoke.call_count,2)

    def test_validation_does_not_accept_truncated_rows_nan_or_booleans(self):
        self.assertTrue(rows_match([[42.000001,'MAIL']],[[42,'MAIL']]))
        for actual in [[],[[42]],[[float('nan'),'MAIL']],[[True,'MAIL']],None]:
            self.assertFalse(rows_match(actual,[[42,'MAIL']]))

    def test_old_private_service_identity_is_rejected(self):
        opener=Mock()
        opener.open.return_value=io.BytesIO(b'{"status":"ok","duckdb":"2.0.0"}')
        with self.assertRaises(ValueError):health(opener,self.config(),'token')

    def test_full_worker_checkpoints_all_18_requests_with_mock_transports(self):
        import boto3
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            job=root/'job';job.mkdir()
            config=self.config()
            config.update(region='us-east-1',secret_id='secret',lambda_code_sha256='lambda-sha',
                          input_objects=[{'key':'file','bytes':1,'etag':'etag'}])
            config['input']['bucket']={'bucket':'input-bucket'}
            config['settings']['memory']=3008
            config_path=root/'config.json';config_path.write_text(json.dumps(config))
            settings={'cases':schedule(3),'expected':{q:[[42]] for q in ['q6','q1','q12']},
                      'package_sha256':'package','input_identity':'input',
                      'bucket':'artifact-bucket','report_prefix':'reports/run/'}
            (job/'settings.json').write_text(json.dumps(settings))
            clients={name:Mock() for name in ['lambda','s3','secretsmanager']}
            session=SimpleNamespace(client=lambda name,**kw:clients[name])
            clients['lambda'].get_function_configuration.return_value={
                'CodeSha256':'lambda-sha','MemorySize':3008}
            clients['s3'].head_object.return_value={'ContentLength':1,'ETag':'etag'}
            clients['secretsmanager'].get_secret_value.return_value={'SecretString':'token'}
            counters={'ec2':0,'lambda':0}
            def envelope(query):
                return {'result':{'queries':{query:[[42]]}},'measurement':{'queries':{query:{
                    'connect_time':10,'setup_time':20,'query_time':30}}}}
            def invoke(**kwargs):
                query=json.loads(kwargs['Payload'])['queries'][0]
                counters['lambda']+=1
                body={'result':envelope(query),'is_cold':counters['lambda']==1,
                      'request_id':str(counters['lambda'])}
                return {'StatusCode':200,'Payload':io.BytesIO(json.dumps({'body':json.dumps(body)}).encode()),
                        'LogResult':self.meter()}
            clients['lambda'].invoke.side_effect=invoke
            def open_request(req,**kw):
                if req.full_url.endswith('/health'):
                    body={'status':'ready','package_sha256':'package','input_identity':'input',
                          'threads':2,'duckdb_memory_mb':1536,
                          'benchmark_queries_submitted':counters['ec2']}
                else:
                    counters['ec2']+=1
                    query=json.loads(req.data)['query']
                    body={'result':envelope(query),'first_request':counters['ec2']==1,'app_handler_s':.1}
                return io.BytesIO(json.dumps(body).encode())
            opener=SimpleNamespace(open=open_request)
            def path(value):
                return config_path if str(value)=='/opt/sebs-parallel/config.json' else Path(value)
            with patch.object(boto3,'Session',return_value=session), \
                 patch.object(worker,'Path',side_effect=path), \
                 patch.object(worker.urllib.request,'build_opener',return_value=opener):
                worker.run(job)
            status=json.loads((job/'status.json').read_text())
            self.assertEqual(status['state'],'complete')
            self.assertEqual(status['valid'],18)
            self.assertEqual(counters,{'ec2':9,'lambda':9})
            records=json.loads((job/'records.json').read_text())
            self.assertTrue(all(r['valid'] for r in records))
            self.assertEqual(clients['lambda'].invoke.call_count,9)

    def test_launcher_source_compiles_and_duplicate_local_run_cannot_submit(self):
        compile('REQUEST={}\n'+host.LAUNCH,'launch','exec')
        with tempfile.TemporaryDirectory() as folder:
            directory=Path(folder);job=directory/'runs'/'baseline';job.mkdir(parents=True)
            client=Mock()
            with patch.object(host,'context',return_value=(directory,{},client,job)):
                host.start(directory,'baseline',3)
            client.assert_not_called()


if __name__=='__main__':unittest.main()

"""Offline installer/runtime checks; never connect to AWS or execute benchmark SQL."""
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from evaluation.sql import parallel_ec2
from evaluation.sql.parallel_ec2_runtime import Application, Handler


class RuntimeTests(unittest.TestCase):
    def application(self):
        config = {'input': {'queries': ['q1','q6'], 'tables': {'lineitem': ['a']}},
                  'settings': {'threads': 2, 'duckdb-memory-mb': 1536, 'profile': False},
                  'region': 'us-east-1'}
        native = Mock()
        native.handler.return_value = {'result': {'queries': {'q6': [[42]]}}}
        credentials = SimpleNamespace(get_frozen_credentials=lambda: SimpleNamespace(
            access_key='fixture-access', secret_key='fixture-secret', token='fixture-token'))
        return Application(config, native, credentials)

    def test_exact_native_handler_payload_with_fresh_credentials(self):
        app = self.application()
        with patch.dict(os.environ, {}, clear=True):
            output = app.execute({'query':'q6'})
            self.assertEqual(os.environ['AWS_SESSION_TOKEN'], 'fixture-token')
            self.assertEqual(app.native.handler.call_args.args[0]['queries'], ['q6'])
            self.assertEqual(app.native.handler.call_args.args[0]['memory_limit_mb'], 1536)
            self.assertEqual(app.native.handler.call_args.args[0]['threads'], 2)
            self.assertFalse(app.native.handler.call_args.args[0]['profile'])
            self.assertTrue(output['first_request'])
            self.assertFalse(app.execute({'query':'q6'})['first_request'])
        self.assertEqual(app.config['input']['queries'], ['q1','q6'])

    def test_invalid_or_arbitrary_sql_never_reaches_native_handler(self):
        for payload in [{'query':'q21'}, {'query':'SELECT 1'}, {'query':['q6']},
                        {'query':'q6','sql':'DROP TABLE lineitem'}, [], {}]:
            app = self.application()
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                app.execute(payload)
            app.native.handler.assert_not_called()

    def handler(self):
        handler = Handler.__new__(Handler)
        handler.server = SimpleNamespace(token='token', application=self.application(), identity={'duckdb':'2.0.0'})
        handler.path = '/query'
        handler.headers = {'Authorization':'Bearer token','Content-Length':'14'}
        handler.rfile = io.BytesIO(b'{"query":"q6"}')
        handler.respond = Mock()
        return handler

    def test_unauthorized_request_and_health_do_not_execute_sql(self):
        handler = self.handler()
        handler.headers['Authorization'] = 'wrong'
        handler.do_POST()
        self.assertEqual(handler.respond.call_args.args[0], 401)
        handler.server.application.native.handler.assert_not_called()
        handler.headers['Authorization'] = 'Bearer token'
        handler.path = '/health'
        handler.do_GET()
        self.assertEqual(handler.respond.call_args.args[0], 200)
        self.assertEqual(handler.respond.call_args.args[1]['benchmark_queries_submitted'], 0)
        handler.server.application.native.handler.assert_not_called()

    def test_native_exception_does_not_expose_credentials_or_retry(self):
        handler = self.handler()
        handler.server.application.native.handler.side_effect = RuntimeError('CREATE SECRET fixture-secret')
        with patch.dict(os.environ, {}, clear=True):
            handler.do_POST()
        self.assertEqual(handler.respond.call_args.args[0], 500)
        self.assertNotIn('fixture-secret', str(handler.respond.call_args))
        self.assertEqual(handler.server.application.native.handler.call_count, 1)


class InstallerTests(unittest.TestCase):
    def test_generated_remote_program_compiles_and_quotes_configuration(self):
        request = {'role':'server','bucket':'bucket','region':'us-east-1'}
        program = 'import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+parallel_ec2.REMOTE_INSTALL
        compile(program,'remote-install','exec')

    def test_health_wait_rejects_old_service_and_accepts_only_expected_identity(self):
        config={'package_sha256':'expected','input_identity':'sf10'}
        for response in [None,{}, {'status':'ok','duckdb':'2.0.0'},
                         {'status':'ready','package_sha256':'old','input_identity':'sf10',
                          'package_members_match':True}]:
            self.assertFalse(parallel_ec2.health_identity_matches(response,config))
        self.assertTrue(parallel_ec2.health_identity_matches({'status':'ready',
            'package_sha256':'expected','input_identity':'sf10','package_members_match':True},config))
        program=parallel_ec2.install_program({'role':'driver'})
        compile(program,'guarded-install','exec')
        import inspect
        program=('import json\nREQUEST={}\n'+inspect.getsource(parallel_ec2.health_identity_matches)+
                 '\n'+parallel_ec2.REMOTE_VERIFY_DRIVER)
        compile(program,'driver-recheck','exec')

    def test_policy_scoped_to_inputs_and_exact_native_lambda(self):
        plan = {'input_objects':[{'key':'710.sql-query-0-input/large/lineitem/a'},
                                 {'key':'710.sql-query-0-input/large/orders/b'}],
                'input':{'bucket':{'bucket':'sebs-benchmarks-fixture'}},
                'region':'us-east-1','account':'account','function':'native-function'}
        policy = parallel_ec2.scoped_policy(plan)
        self.assertEqual(policy['Statement'][0]['Resource'],
                         'arn:aws:s3:::sebs-benchmarks-fixture/710.sql-query-0-input/large/*')
        self.assertEqual(policy['Statement'][0]['Action'], 's3:GetObject')
        self.assertEqual(policy['Statement'][1]['Resource'],
                         'arn:aws:lambda:us-east-1:account:function:native-function')
        self.assertNotIn('s3:PutObject', str(policy))

    def test_resume_requires_matching_terminal_zero_query_access_failure(self):
        def failed():
            return {'status':'failed','benchmark_queries_submitted':0,'error_type':'ClientError',
                    'error':'An error occurred (403) when calling the HeadObject operation'}
        reports={'server':failed(),'driver':failed()}
        parallel_ec2.require_failed_access_reports(reports,'initial')
        for change in [{'status':'ready'},{'benchmark_queries_submitted':1},
                       {'attempt_id':'old'},{'error':'different failure'},
                       {'error_type':'TimeoutError'}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                parallel_ec2.require_failed_access_reports(
                    {'server':{**failed(),**change},'driver':failed()},'initial')
        with self.assertRaises(ValueError):
            parallel_ec2.require_failed_access_reports({'server':failed()},'initial')

    def test_recorded_install_never_silently_resubmits(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            (directory/'install.json').write_text('{"state":"submitted"}')
            client = Mock()
            with patch.object(parallel_ec2,'live_context',return_value=(directory,{},client)):
                result = parallel_ec2.install(directory)
            self.assertEqual(result['state'],'submitted')
            client.assert_not_called()


if __name__ == '__main__':
    unittest.main()

"""Native SeBS attachment tests; no deployment, credentials export or real queries."""
import base64
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from click.testing import CliRunner
from sebs.cli import cli
from sebs.experiments.config import Config
from sebs.experiments.sql_parallel import SqlParallel
from sebs.aws.triggers import LibraryTrigger
from sebs.faas.function import ExecutionResult

ROOT=Path(__file__).resolve().parents[1]


def fixtures():
    config=json.loads((ROOT/'configs/sql-parallel-aws.example.json').read_text())
    config['experiments'].update(update_code=False,update_storage=False)
    config['experiments']['sql-parallel'].update({'workers':[1],'queries':['q6'],'repetitions':1,'input-size':'large'})
    data={'bucket':{'bucket':'sebs-benchmarks-fixture','input':'input','output':'output'},
          'tables':{'lineitem':['input/file']},'scale_factor':10,'access_mode':'httpfs'}
    attachment={'schema_version':1,'region':'us-east-1','account':'111','code_sha256':base64.b64encode(b'0'*32).decode(),
        'input':data,'input_identity':hashlib.sha256(json.dumps(data,sort_keys=True).encode()).hexdigest(),
        'expected':{'q6':[[42]]},'concurrency_budget':10,'input_objects':[{'key':'input/file','bytes':1,'etag':'etag'}],
        'deployment':{'name':'aws','region':'us-east-1','credentials':{'account_id':'111'},'resources':{}},
        'function':{'name':'fn','benchmark':'710.sql-query','arn':'arn:aws:lambda:us-east-1:111:function:fn',
           'hash':'source','runtime':'python3.12','role':'arn:aws:iam::111:role/lambda','bucket':None,'triggers':[],
           'config':{'architecture':'x64','memory':3008,'timeout':300,
                     'runtime':{'language':'python','version':'3.12','language-variant':'default'}}}}
    clients={name:Mock() for name in ['sts','lambda','s3']}
    clients['sts'].get_caller_identity.return_value={'Account':'111'}
    clients['lambda'].get_function_configuration.return_value={'CodeSha256':attachment['code_sha256'],
        'MemorySize':3008,'State':'Active','LastUpdateStatus':'Successful','Runtime':'python3.12','Architectures':['x86_64']}
    clients['s3'].head_object.return_value={'ContentLength':1,'ETag':'etag'}
    session=SimpleNamespace(client=lambda name,**kw:clients[name])
    return config,attachment,clients,session


class SqlAttachmentTests(unittest.TestCase):
    def test_check_only_uses_native_trigger_without_deployment_or_sql(self):
        config,data,clients,session=fixtures()
        experiment=SqlParallel(Config.deserialize(config['experiments']))
        with tempfile.TemporaryDirectory() as folder:
            result=experiment.prepare_existing(data,folder,session,check_only=True)
            self.assertEqual(result['status'],'ATTACHMENT_READY')
            self.assertIsInstance(experiment._trigger,LibraryTrigger)
            self.assertFalse((Path(folder)/'sql-parallel').exists())
            for name,client in clients.items():
                for call in client.mock_calls:
                    self.assertTrue(call[0].startswith(('get_','head_')),(name,call[0]))

    def test_native_experiment_runs_frozen_validation_without_reference_sql(self):
        config,data,clients,session=fixtures()
        experiment=SqlParallel(Config.deserialize(config['experiments']))
        with tempfile.TemporaryDirectory() as folder:
            experiment.prepare_existing(data,folder,session)
            count=[0]
            def invoke(payload):
                count[0]+=1
                result=ExecutionResult();result.request_id=str(count[0])
                if payload.get('stage','').endswith('.partial'):body={'key':'partial.parquet'}
                elif payload.get('stage','').endswith('.final'):body={'rows':[[42]]}
                else:body={'queries':{'q6':[[42]]}}
                result.output={'result':{'result':body,'measurement':{}}}
                return result
            with patch.object(experiment._benchmark.module,'_expected_rows',side_effect=AssertionError('No reference SQL')), \
                 patch.object(experiment._trigger,'sync_invoke',side_effect=invoke):
                experiment.run()
            state=json.loads((Path(folder)/'sql-parallel/status.json').read_text())
            self.assertEqual(state['state'],'complete')
            self.assertEqual(state['completed'],2)
            self.assertEqual(count[0],3)
            native=json.loads((Path(folder)/'sql-parallel/invocations.json').read_text())
            self.assertEqual(native['config']['deployment']['credentials'],{'account_id':'111'})
            clients['lambda'].invoke.assert_not_called()

    def test_updates_wrong_identity_and_over_quota_settings_are_rejected(self):
        for fault in ['updates','account','code','quota','input','credentials']:
            config,data,clients,session=fixtures()
            if fault=='updates':config['experiments']['update_code']=True
            elif fault=='account':clients['sts'].get_caller_identity.return_value={'Account':'other'}
            elif fault=='code':clients['lambda'].get_function_configuration.return_value['CodeSha256']='changed'
            elif fault=='quota':config['experiments']['sql-parallel']['workers']=[16]
            elif fault=='input':data['input_identity']='changed'
            else:data['deployment']['credentials']['secret_key']='must-not-export'
            with self.subTest(fault=fault),tempfile.TemporaryDirectory() as folder:
                with self.assertRaises(ValueError):
                    SqlParallel(Config.deserialize(config['experiments'])).prepare_existing(data,folder,session,check_only=True)
                clients['lambda'].invoke.assert_not_called()

    def test_cli_attachment_bypasses_resource_initialization(self):
        config,data,clients,session=fixtures()
        with CliRunner().isolated_filesystem():
            Path('config.json').write_text(json.dumps(config))
            Path('attachment.json').write_text(json.dumps(data))
            with patch('sebs.cli.parse_common_params',side_effect=AssertionError('No deployment initialization')), \
                 patch('sebs.experiments.sql_attachment.run_attached') as run:
                result=CliRunner().invoke(cli,['experiment','invoke','sql-parallel','--config','config.json',
                    '--attachment','attachment.json','--attachment-check-only','--output-dir','out'])
            self.assertEqual(result.exit_code,0,result.output)
            self.assertTrue(run.call_args.args[3])


if __name__=='__main__':unittest.main()

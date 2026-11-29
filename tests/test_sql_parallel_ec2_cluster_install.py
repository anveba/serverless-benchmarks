"""Offline stage installation and immutable readiness checks; no AWS calls."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from evaluation.sql import parallel_ec2_cluster_install as module
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from tests.test_sql_parallel_ec2_cluster import plan


class InstallTests(unittest.TestCase):
    def test_remote_programs_compile_and_health_requires_correct_identity(self):
        for script in [module.REMOTE_INSTALL,module.DRIVER_PROBE]:
            compile(module.remote_program(script,{}),'remote-install','exec')
        expected={'worker':1,'package_sha256':'new','config_sha256':'config'}
        good={**expected,'status':'ready','benchmark_queries_submitted':0}
        self.assertTrue(module.health_matches(good,expected))
        for change in [{'package_sha256':'old'},{'config_sha256':'stale'},{'worker':2},
                       {'benchmark_queries_submitted':1},{'status':'installing'}]:
            self.assertFalse(module.health_matches({**good,**change},expected))

    def fixture(self, root):
        p=plan()
        p.update(account='account',driver_id='existing-driver',artifact_bucket='owned',secret_id='secret-arn',
                 foundation_dir='foundation',allocation={'memory':3008,'threads':2,'duckdb-memory-mb':1536,'profile':False},
                 input_objects=[{'key':'input/lineitem/a.parquet','bytes':1,'etag':'hash'}])
        with ZipFile(root/'package.zip','w') as bundle:bundle.writestr('function/function.py','# native')
        p['package_sha256']=hashlib.sha256((root/'package.zip').read_bytes()).hexdigest()
        outputs=[];ids=[]
        for i in range(1,9):
            instance='existing-server' if i==1 else 'i-'+str(i)
            ids.append(instance)
            outputs.extend([{'OutputKey':'Worker'+str(i)+'Id','OutputValue':instance},
                            {'OutputKey':'Worker'+str(i)+'Ip','OutputValue':'10.0.0.'+str(i)}])
        (root/'bootstrap-status.json').write_text(json.dumps({'all_ready':True,'instances':{key:{} for key in ids}}))
        return p,{'StackStatus':'CREATE_COMPLETE','Outputs':outputs}

    def test_install_stages_frozen_package_and_dispatches_exactly_eight_workers(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);p,stack=self.fixture(root)
            clients={name:Mock() for name in ['cloudformation','s3','ssm']}
            clients['ssm'].send_command.return_value={'Command':{'CommandId':'fixture'}}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)), \
                 patch.object(module,'owned_stack',return_value=stack),patch.object(module,'require_idle'):
                receipt=module.install(root)
                module.install(root)
            self.assertEqual(clients['ssm'].send_command.call_count,8)
            self.assertEqual(clients['s3'].put_object.call_count,12)
            self.assertEqual(len(receipt['workers']),8)
            self.assertEqual(receipt['workers'][0]['instance_id'],'existing-server')
            for item in receipt['workers']:
                self.assertIn('config_sha256',item['health'])
                self.assertEqual(item['health']['runtime_sha256'],hashlib.sha256(
                    (Path(module.__file__).parent/'parallel_ec2_cluster_runtime.py').read_bytes()).hexdigest())
            self.assertEqual(json.loads((root/'installation.json').read_text())['state'],'submitted')

    def test_changed_package_stops_before_upload_or_dispatch(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);p,stack=self.fixture(root)
            (root/'package.zip').write_bytes(b'changed')
            client=Mock()
            with patch.object(module,'cluster_context',return_value=(root,p,client)), \
                 patch.object(module,'owned_stack',return_value=stack),patch.object(module,'require_idle'):
                with self.assertRaisesRegex(ValueError,'package differs'):module.install(root)
            self.assertEqual(client.call_args_list[0].args,('cloudformation',))
            self.assertEqual(client.call_count,1)
            self.assertFalse((root/'installation.json').exists())

    def test_driver_probe_checks_every_worker_and_is_not_repeated_after_success(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);p,stack=self.fixture(root)
            clients={name:Mock() for name in ['cloudformation','s3','ssm']}
            clients['ssm'].send_command.return_value={'Command':{'CommandId':'fixture'}}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)), \
                 patch.object(module,'owned_stack',return_value=stack),patch.object(module,'require_idle'):
                receipt=module.install(root)
            clients['ssm'].send_command.reset_mock()
            clients['ssm'].get_command_invocation.return_value={'Status':'Success'}
            by_key={}
            driver={'installation':receipt['installation'],'status':'ready','workers':{},'benchmark_queries_submitted':0}
            for item in receipt['workers']:
                health={**item['health'],'status':'ready','benchmark_queries_submitted':0}
                report={'installation':receipt['installation'],'status':'ready','phase':'ready','health':health}
                by_key[item['request']['report_key']]=json.dumps(report).encode()
                driver['workers'][str(item['worker'])]={'instance_id':item['instance_id'],'health':health}
            by_key[receipt['reports']+'driver.json']=json.dumps(driver).encode()
            clients['s3'].get_object.side_effect=lambda **kw:{'Body':io.BytesIO(by_key[kw['Key']])}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)):
                module.install_status(root)
                self.assertEqual(clients['ssm'].send_command.call_args.kwargs['InstanceIds'],['existing-driver'])
                module.install_status(root)
                module.install_status(root)
            clients['ssm'].send_command.assert_called_once()
            self.assertTrue(json.loads((root/'driver-readiness.json').read_text())['all_ready'])

    def test_configuration_covers_frozen_namespace_and_limits(self):
        p=plan();p.update(allocation={'memory':3008,'threads':2,'duckdb-memory-mb':1536},
            input_objects=[],package_sha256='sha',secret_id='secret-arn')
        config=module.worker_config(p,2,'i-2','10.0.0.2',{'function.py':'hash'})
        expected=module.expected_health(config,'runtime','base')
        self.assertEqual(expected['config_sha256'],canonical_sha(config))
        self.assertFalse(config['settings']['profile'])
        self.assertFalse(config['settings']['s3-accounting'])
        self.assertEqual(config['worker_index'],2)
        self.assertEqual(config['stage_prefix'],p['stage_prefix'])


if __name__=='__main__':unittest.main()

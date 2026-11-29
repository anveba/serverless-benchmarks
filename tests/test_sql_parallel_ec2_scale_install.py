"""32-worker setup binds prior identities, backs up old settings and probes every VM."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from evaluation.sql import parallel_ec2_scale_install as module
from tests import test_sql_parallel_ec2_cluster_install as fixtures


class ScaleInstallTests(unittest.TestCase):
    def fixture(self,root):
        p,stack=fixtures.InstallTests().fixture(root)
        parent=root/'parent';parent.mkdir()
        p.update(max_workers=32,parent_dir=str(parent))
        for i in range(9,33):
            stack['Outputs'].extend([{'OutputKey':'Worker'+str(i)+'Id','OutputValue':'i-'+str(i)},
                                    {'OutputKey':'Worker'+str(i)+'Ip','OutputValue':'10.0.0.'+str(i)}])
        ids=[r['OutputValue'] for r in stack['Outputs'] if r['OutputKey'].endswith('Id')]
        (root/'bootstrap-status.json').write_text(json.dumps({'all_ready':True,'instances':{i:{} for i in ids}}))
        previous={'installation':'previous','workers':[
            {'worker':i,'instance_id':'existing-server' if i==1 else 'i-'+str(i),'ip':'10.0.0.'+str(i),
             'health':{'config_sha256':'old-config-'+str(i),'worker':i}} for i in range(1,9)]}
        (parent/'installation.json').write_text(json.dumps(previous))
        return p,stack

    def test_exactly_thirty_two_dispatches_and_first_eight_refresh_bindings(self):
        with tempfile.TemporaryDirectory() as folder,contextlib.redirect_stdout(io.StringIO()):
            root=Path(folder);p,stack=self.fixture(root)
            clients={name:Mock() for name in ['cloudformation','s3','ssm']}
            clients['ssm'].send_command.return_value={'Command':{'CommandId':'fixture'}}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)), \
                 patch.object(module,'owned_stack',return_value=stack),patch.object(module,'require_idle'), \
                 patch.object(module,'require_previous_runs'):
                receipt=module.install(root);module.install(root)
            self.assertEqual(clients['ssm'].send_command.call_count,32)
            self.assertEqual(len(receipt['workers']),32)
            for node in receipt['workers']:
                request=node['request']
                self.assertEqual(node['health']['max_workers'],32)
                self.assertEqual(request['root'],'/opt/sebs-sql-cluster/'+p['owner'])
                self.assertEqual('previous_installation' in request,node['worker']<=8)
                if node['worker']<=8:
                    self.assertEqual(request['previous_installation'],'previous')
                    self.assertEqual(request['previous_config_sha256'],'old-config-'+str(node['worker']))
            clients['ssm'].send_command.reset_mock()
            clients['ssm'].get_command_invocation.return_value={'Status':'Success'}
            by_key={};driver={'installation':receipt['installation'],'status':'ready','workers':{}}
            for node in receipt['workers']:
                health={**node['health'],'status':'ready','benchmark_queries_submitted':0}
                by_key[node['request']['report_key']]=json.dumps({'installation':receipt['installation'],
                    'status':'ready','health':health}).encode()
                driver['workers'][str(node['worker'])]={'health':health}
            by_key[receipt['reports']+'driver.json']=json.dumps(driver).encode()
            clients['s3'].get_object.side_effect=lambda **kw:{'Body':io.BytesIO(by_key[kw['Key']])}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)):
                module.install_status(root);module.install_status(root)
            clients['ssm'].send_command.assert_called_once()
            self.assertTrue(json.loads((root/'driver-readiness.json').read_text())['all_ready'])

    def test_remote_refresh_guards_and_backups_precede_service_stop(self):
        compile(module.remote_program(module.REMOTE_INSTALL,{}),'scale-install','exec')
        compile(module.remote_program(module.DRIVER_PROBE,{}),'scale-probe','exec')
        code=module.REMOTE_INSTALL
        self.assertIn("old==REQUEST.get('previous_installation')",code)
        self.assertIn("REQUEST['previous_config_sha256']",code)
        self.assertIn("REQUEST['previous_health']",code)
        self.assertLess(code.index("(backup/'service.unit').write_bytes"),code.index("['systemctl','stop','sebs-sql-cluster.service']"))
        self.assertIn("not (root/'retired-service.json').exists()",code)
        self.assertNotIn('native.handler(',code)
        self.assertNotIn('lambda.invoke(',code)

    def test_missing_bootstrap_stops_before_artifact_writes(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);p,stack=self.fixture(root)
            (root/'bootstrap-status.json').write_text('{"all_ready":false}')
            clients={name:Mock() for name in ['cloudformation','s3','ssm']}
            with patch.object(module,'cluster_context',return_value=(root,p,clients.__getitem__)), \
                 patch.object(module,'owned_stack',return_value=stack):
                with self.assertRaisesRegex(ValueError,'bootstrap READY'):module.install(root)
            clients['s3'].put_object.assert_not_called()
            clients['ssm'].send_command.assert_not_called()


if __name__=='__main__':unittest.main()

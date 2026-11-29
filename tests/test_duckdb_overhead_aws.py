import ast
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import tempfile
import types
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / 'benchmarks').is_dir(): ROOT = Path.cwd()
import sys
sys.path.insert(0, str(ROOT))

try:
    from evaluation.sql import duckdb_overhead_aws as study
except ImportError:
    spec = importlib.util.spec_from_file_location('evaluation.sql.duckdb_overhead_aws',
                                                  Path(__file__).with_name('duckdb_overhead_aws.py'))
    study = importlib.util.module_from_spec(spec); spec.loader.exec_module(study)


class DeploymentTests(unittest.TestCase):
    def plan(self):
        return {'owner':'a'*32,'region':'us-east-1','account':'123456789012',
            'bucket':'sebs-duckdb-diagnostic-fixture','stack_name':'sebs-duckdb-diagnostic-fixture',
            'function_name':'sebs-duckdb-diagnostic-fixture','preflight':{
                'vpc_id':'vpc-test','subnet_id':'subnet-test','ami':'ami-test'}}

    def artifact(self):
        return {'key':'artifacts/frozen.zip','sha256':'a'*64,
                'image':'public.ecr.aws/lambda/python@sha256:'+'b'*64}

    def test_template_is_private_owned_and_reuses_pinned_artifact(self):
        plan=self.plan();artifact=self.artifact();document=study.template(plan,artifact,'/dev/sda1')
        r=document['Resources'];self.assertEqual(len([x for x in r.values() if x['Type']=='AWS::EC2::Instance']),2)
        self.assertNotIn('AWS::Lambda::Url',[x['Type'] for x in r.values()])
        for group in ('DriverGroup','ServerGroup'):
            self.assertNotIn('SecurityGroupIngress',r[group]['Properties'])
        access=r['PrivateAccess']['Properties']
        self.assertEqual(access['SourceSecurityGroupId'],{'Ref':'DriverGroup'})
        self.assertNotIn('CidrIp',access)
        self.assertEqual(r['Function']['Properties']['Code'],{'S3Bucket':{'Ref':'Bucket'},'S3Key':artifact['key']})
        self.assertEqual(r['Function']['Properties']['MemorySize'],2048)
        self.assertEqual(r['Bucket']['Properties']['Tags'][0]['Value'],plan['owner'])
        for instance in ('Server','Driver'):
            self.assertTrue(r[instance]['Properties']['BlockDeviceMappings'][0]['Ebs']['DeleteOnTermination'])
            self.assertEqual(r[instance]['Properties']['MetadataOptions']['HttpTokens'],'required')

    def test_bootstrap_shell_and_embedded_python_parse_without_secret_logging_or_sql(self):
        for role in ('server','driver'):
            script,variables=study.bootstrap(self.plan(),self.artifact(),role)['Fn::Base64']['Fn::Sub']
            placeholders=set(re.findall(r'\$\{([^}]+)\}',script))
            self.assertEqual(placeholders,set(variables))
            script=script.replace('${SecretId}','secret-arn').replace('${ServerIp}','10.0.0.4')
            result=subprocess.run(['bash','-n'],input=script,text=True,capture_output=True)
            self.assertEqual(result.returncode,0,result.stderr)
            embedded=script.split("<<'DOWNLOAD'\n",1)[1].split('\nDOWNLOAD',1)[0]
            ast.parse(embedded)
            self.assertNotIn('set -x',script)
            self.assertNotIn('AKIA',script)
            self.assertNotIn('call dbgen',script.lower())
            if role=='server':self.assertIn('--memory 2048m',script)

    def test_foreign_stack_owner_rejected(self):
        cf=Mock();cf.describe_stacks.return_value={'Stacks':[{'Tags':[{'Key':'sebs.diagnostic.owner','Value':'other'}]}]}
        with self.assertRaisesRegex(ValueError,'owner'):study.stack_info(cf,self.plan())

    def test_cleanup_preview_never_mutates_or_deletes_data(self):
        cf=Mock();s3=Mock();plan=self.plan()
        cf.get_paginator.return_value.paginate.return_value=[{'StackResourceSummaries':[
            {'ResourceType':'AWS::EC2::Instance','PhysicalResourceId':'i-test'}]}]
        with patch.object(study,'context',return_value=(plan,cf,s3)),patch.object(study,'stack_info',
            return_value={'StackName':plan['stack_name'],'StackId':'stack','StackStatus':'UPDATE_COMPLETE'}):
            study.cleanup(Path('/tmp/unused'),False)
        cf.delete_stack.assert_not_called();s3.delete_objects.assert_not_called()
        s3.get_paginator.assert_not_called()

    def test_cleanup_refuses_foreign_bucket_and_reports_partial_object_delete(self):
        cf=Mock();s3=Mock();plan=self.plan()
        stack={'StackName':plan['stack_name'],'StackId':'stack','StackStatus':'UPDATE_COMPLETE'}
        cf.get_paginator.return_value.paginate.return_value=[]
        with tempfile.TemporaryDirectory() as temp,patch.object(study,'context',return_value=(plan,cf,s3)),\
                patch.object(study,'stack_info',return_value=stack):
            s3.get_bucket_tagging.return_value={'TagSet':[{'Key':'sebs.diagnostic.owner','Value':'other'}]}
            with self.assertRaisesRegex(ValueError,'ownership'):study.cleanup(Path(temp),True)
            cf.delete_stack.assert_not_called()
            s3.get_bucket_tagging.return_value={'TagSet':[{'Key':'sebs.diagnostic.owner','Value':plan['owner']}]}
            s3.get_paginator.return_value.paginate.return_value=[{'Contents':[{'Key':'reports/keep'}]}]
            s3.delete_objects.return_value={'Errors':[{'Key':'reports/keep','Code':'AccessDenied'}]}
            with self.assertRaisesRegex(RuntimeError,'could not'):study.cleanup(Path(temp),True)
            cf.delete_stack.assert_not_called()

    def test_deploy_orders_foundation_upload_and_compute_with_preserved_package(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);base=folder/'base.zip'
            with ZipFile(base,'w') as z:z.writestr('duckdb_overhead_entry.py','fixture')
            study.save(folder/'local-data.json',{'files':[]})
            study.save(folder/'build/build-status.json',{'state':'complete','archive':str(base),
                                                       'archive_sha256':study.digest(base)})
            study.save(folder/'build/base-image.json',{'RepoDigests':[self.artifact()['image']]})
            plan=self.plan();plan['input_manifest_sha256']=study.digest(folder/'local-data.json')
            cf=Mock();s3=Mock();ec2=Mock()
            ec2.describe_images.return_value={'Images':[{'RootDeviceName':'/dev/sda1'}]}
            s3.get_bucket_tagging.return_value={'TagSet':[{'Key':'sebs.diagnostic.owner','Value':plan['owner']}]}
            stack={'StackId':'stack','StackStatus':'CREATE_COMPLETE'}
            with patch.object(study,'check_data',return_value={'files':[]}),\
                 patch.object(study,'context',return_value=(plan,cf,s3)),\
                 patch.object(study,'stack_info',side_effect=[None,stack]),\
                 patch('boto3.client',return_value=ec2):
                study.deploy(folder)
            cf.create_stack.assert_called_once();cf.update_stack.assert_called_once()
            self.assertEqual(json.loads(cf.create_stack.call_args.kwargs['TemplateBody']),study.foundation(plan))
            self.assertTrue((folder/'foundation-submitted.json').exists())
            self.assertTrue((folder/'compute-submitted.json').exists())
            artifact=json.loads((folder/'deployment-artifact.json').read_text())
            self.assertEqual(study.digest(folder/'deployment.zip'),artifact['sha256'])
            with ZipFile(folder/'deployment.zip') as z:
                self.assertEqual(z.read('duckdb_overhead_entry.py'),b'fixture')
                self.assertIn('duckdb_overhead_runtime.py',z.namelist())

    def test_runtime_adapter_returns_cpu_timings_and_runtime_on_noop_only(self):
        path=Path(study.__file__).with_name('duckdb_overhead_runtime.py')
        fake=types.SimpleNamespace(handler=Mock(return_value={'query':'q6'}))
        spec=importlib.util.spec_from_file_location('diagnostic_runtime_fixture',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,{'duckdb_overhead_entry':fake}):spec.loader.exec_module(module)
        output=module.handler({'query':'q6'},None)
        self.assertNotIn('runtime',output)
        self.assertTrue(all(v>=0 for v in output['wrapper'].values()))
        with patch.object(module,'runtime',return_value={'python':'3.12'}):
            self.assertEqual(module.handler({'query':'noop'},None)['runtime'],{'python':'3.12'})

    def test_readiness_program_parses_and_only_invokes_noop(self):
        source=study.READY.replace('__EXPECTED__',repr({'sources':{},'manifest_sha256':'hash',
            'python':'3.12.16','report_prefix':'reports/ready/','function_sha256':'hash'}))
        tree=ast.parse(source)
        invocations=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and
                     isinstance(n.func,ast.Attribute) and n.func.attr=='invoke']
        self.assertEqual(len(invocations),1)
        self.assertIn("json.dumps({'query':'noop'})",source)
        self.assertNotIn('run_sql(',source)
        self.assertNotIn('token)',source.split("print(json.dumps",1)[-1])

    def test_not_ready_host_never_writes_success_or_replays_sql(self):
        cf=Mock();s3=Mock();ssm=Mock();plan=self.plan()
        stack={'StackStatus':'UPDATE_COMPLETE','Outputs':[
            {'OutputKey':'ServerId','OutputValue':'server'}, {'OutputKey':'DriverId','OutputValue':'driver'}]}
        ssm.send_command.return_value={'Command':{'CommandId':'ready-command'}}
        ssm.get_command_invocation.return_value={'Status':'Success','StandardOutputContent':'BOOTSTRAP_NOT_READY'}
        ssm.get_function_configuration.return_value={'MemorySize':2048}
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            study.save(folder/'build/build-status.json',{'runtime':{'python':'3.12.16','packages':{'boto3':'1.43.123'}},'sources':{},'manifest_sha256':'hash'})
            study.save(folder/'deployment-artifact.json',{'sha256':'a'*64,'adapter_sha256':'adapter'})
            with patch.object(study,'context',return_value=(plan,cf,s3)),\
                 patch.object(study,'stack_info',return_value=stack),patch('boto3.client',return_value=ssm):
                study.ready(folder)
            latest=json.loads((folder/'readiness/latest.json').read_text())
            self.assertFalse(latest['all_ready'])
            self.assertEqual(latest['benchmark_queries'],0)
            s3.get_object.assert_not_called()

    def test_allocation_treatment_changes_only_lambda_memory_and_preserves_snapshots(self):
        plan=self.plan();cf=Mock();lam=Mock()
        sha=study.base64.b64encode(bytes.fromhex('a'*64)).decode()
        lam.get_function_configuration.return_value={'CodeSha256':sha,'MemorySize':2048,
            'State':'Active','LastUpdateStatus':'Successful'}
        original={'Resources':{'Function':{'Properties':{'MemorySize':2048,'Code':{'S3Key':'same.zip'}}},
                               'Server':{'Properties':{'ImageId':'same-ami'}}}}
        cf.get_template.return_value={'TemplateBody':original}
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            study.save(folder/'deployment-artifact.json',{'sha256':'a'*64,'adapter_sha256':'adapter'})
            study.save(folder/'readiness/latest.json',{'all_ready':True})
            with patch.object(study,'context',return_value=(plan,cf,Mock())),\
                 patch.object(study,'stack_info',return_value={'StackId':'stack','StackStatus':'UPDATE_COMPLETE'}),\
                 patch('boto3.client',return_value=lam):
                study.memory(folder,3008)
            after=json.loads(cf.update_stack.call_args.kwargs['TemplateBody'])
            after['Resources']['Function']['Properties']['MemorySize']=2048
            self.assertEqual(after,original)
            self.assertFalse(json.loads((folder/'readiness/latest.json').read_text())['all_ready'])
            self.assertTrue(list((folder/'allocation-treatments').glob('*/request.json')))

    def test_allocation_change_blocks_uncollected_studies(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);study.save(folder/'runs/active/settings.json',{})
            with patch.object(study,'context') as context:
                with self.assertRaisesRegex(ValueError,'Collect'):study.memory(folder,3008)
                context.assert_not_called()


if __name__=='__main__':unittest.main()

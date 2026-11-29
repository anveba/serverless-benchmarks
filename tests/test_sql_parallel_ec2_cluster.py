"""Offline cluster ownership, allocation, and native-stage boundary checks."""
import base64
import json
import tempfile
from botocore.exceptions import ClientError
from evaluation.sql import parallel_ec2_cluster as host
import copy
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from evaluation.sql.parallel_ec2_cluster import template, bootstrap, worker_counts, public_route
from evaluation.sql.parallel_ec2_cluster_runtime import Application, validate_task


def plan():
    return {'owner':'a'*32,'max_workers':8,'server_id':'existing-server','server_ip':'10.0.0.1',
            'role_name':'owned-role','server_group':'sg-server','driver_group':'sg-driver',
            'input':{'bucket':{'bucket':'sebs-benchmarks-owned','output':'output'},
                     'tables':{'lineitem':['input/lineitem/a.parquet'],'orders':['input/orders/a.parquet']}},
            'stage_prefix':'sql-parallel-ec2/'+'a'*32, 'ami':'ami-owned','instance_type':'m7i-flex.large',
            'instance_profile':'owned-profile','subnet_id':'subnet-owned','root_device':'/dev/sda1',
            'container_image':'public.ecr.aws/lambda/python@sha256:abc','stack_name':'owned-cluster',
            'region':'us-east-1','worker_index':1,
            'settings':{'memory':3008,'threads':2,'duckdb-memory-mb':1536,'profile':False}}


class ClusterTests(unittest.TestCase):
    def test_eight_workers_create_seven_instances_and_reuse_first(self):
        p = plan(); document = template(p)
        resources = document['Resources']
        instances = [r for r in resources.values() if r['Type'] == 'AWS::EC2::Instance']
        self.assertEqual(len(instances),7)
        self.assertEqual(document['Outputs']['Worker1Id']['Value'],'existing-server')
        for resource in instances:
            props = resource['Properties']
            self.assertEqual(props['IamInstanceProfile'],'owned-profile')
            self.assertEqual(props['NetworkInterfaces'][0]['GroupSet'],['sg-server'])
            self.assertTrue(props['BlockDeviceMappings'][0]['Ebs']['DeleteOnTermination'])
        rule = resources['StageIngress']['Properties']
        self.assertEqual(rule['SourceSecurityGroupId'],'sg-driver')
        self.assertNotIn('CidrIp',rule)
        self.assertEqual(rule['FromPort'],8081)
        policy = resources['StageAccess']['Properties']['PolicyDocument']['Statement'][0]
        self.assertEqual(policy['Action'],['s3:GetObject','s3:PutObject'])
        self.assertEqual(policy['Resource'],'arn:aws:s3:::sebs-benchmarks-owned/output/'+p['stage_prefix']+'/*')
        self.assertNotIn('existing-server',[r.get('Properties',{}).get('InstanceId') for r in instances])

    def test_bootstrap_has_valid_shell_and_submits_no_queries(self):
        text = base64.b64decode(bootstrap(plan()['container_image'])).decode()
        result = subprocess.run(['bash','-n'],input=text,text=True,capture_output=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertNotIn('benchmark invoke',text)
        self.assertNotIn('lambda invoke',text)
        self.assertIn('cluster-bootstrap.complete',text)
        self.assertEqual(worker_counts(8),[1,2,4,8])
        for value in [True,0,16,32]:
            with self.assertRaises(ValueError):worker_counts(value)

    def test_route_requires_active_internet_gateway(self):
        ec2 = Mock()
        ec2.describe_route_tables.return_value = {'RouteTables':[{'Routes':[
            {'DestinationCidrBlock':'0.0.0.0/0','GatewayId':'igw-owned','State':'active'}]}]}
        self.assertTrue(public_route(ec2,'subnet','vpc'))
        ec2.describe_route_tables.return_value = {'RouteTables':[{'Routes':[
            {'DestinationCidrBlock':'0.0.0.0/0','NatGatewayId':'nat-owned','State':'active'}]}]}
        self.assertFalse(public_route(ec2,'subnet','vpc'))

    def test_stage_boundary_only_accepts_owned_objects_and_fixed_plan(self):
        p=plan()
        task={'stage':'q6.partial','inputs':{'lineitem':['input/lineitem/a.parquet']},
              'output':{'type':'object','prefix':p['stage_prefix']+'/run/partial-0'}}
        self.assertEqual(validate_task(task,p)['operation'],'stage')
        self.assertEqual(validate_task({'query':'q12'},p),{'queries':['q12']})
        final={'stage':'q6.final','inputs':{'partials':['output/'+p['stage_prefix']+'/run/partial.parquet']},
               'output':{'type':'rows'}}
        self.assertEqual(validate_task(final,p)['stage'],'q6.final')
        for bad in [dict(task,sql='arbitrary'),dict(task,bucket='other'),dict(task,stage='q21'),
                    dict(task,inputs={'lineitem':['other/key']}),
                    dict(task,output={'type':'object','prefix':'someone-else/run'}),
                    {'query':'SELECT 1'}]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):validate_task(bad,p)

    def test_worker_uses_native_handler_and_enforces_allocation(self):
        p=plan(); native=SimpleNamespace(validate_event=Mock(),handler=Mock(return_value={'result':{'rows':[[42]]}}))
        credentials=Mock(); credentials.get_frozen_credentials.return_value=SimpleNamespace(
            access_key='fixture-key',secret_key='fixture-secret',token='fixture-token')
        app=Application(p,native,credentials)
        with patch.dict(os.environ,{}):
            result=app.execute({'query':'q6'})
        event=native.handler.call_args.args[0]
        self.assertEqual(event['queries'],['q6'])
        self.assertEqual(event['memory_limit_mb'],1536)
        self.assertEqual(event['threads'],2)
        self.assertFalse(event['profile'])
        self.assertTrue(result['first_request'])
        native.validate_event.assert_called_once()
        with self.assertRaises(ValueError):app.execute({'query':'q6','threads':99})
        native.handler.assert_called_once()
        self.assertNotIn('queries',p['input'])



class ProvisionTests(unittest.TestCase):
    def fixture(self, folder):
        root = Path(folder)
        p = plan()
        p.update(new_vms=7, foundation_dir='foundation', package_sha256='package', vcpus_per_worker=2)
        for name, value in [('plan.json', p), ('preflight.json', {'ready_to_plan_launch': True}),
                            ('template.json', template(p))]:
            (root / name).write_text(json.dumps(value))
        return root, p

    def clients(self):
        cf = Mock()
        cf.describe_stacks.side_effect = ClientError(
            {'Error': {'Code': 'ValidationError', 'Message': 'Stack does not exist'}}, 'DescribeStacks')
        cf.create_stack.return_value = {'StackId': 'owned-cluster-arn'}
        return cf, lambda name: cf if name == 'cloudformation' else (_ for _ in ()).throw(AssertionError(name))

    def test_launch_records_named_iam_create_once_and_only_seven_instances(self):
        with tempfile.TemporaryDirectory() as folder:
            root, p = self.fixture(folder)
            cf, client = self.clients()
            with patch.object(host, 'cluster_context', return_value=(root, p, client)), \
                 patch.object(host, 'prelaunch_checks') as checks:
                result = host.launch(root)
                self.assertEqual(result['state'], 'submitted')
                checks.assert_called_once()
                host.launch(root)
            cf.create_stack.assert_called_once()
            call = cf.create_stack.call_args.kwargs
            self.assertEqual(call['Capabilities'], ['CAPABILITY_NAMED_IAM'])
            self.assertEqual(call['ClientRequestToken'], p['owner'] + '-launch')
            doc = json.loads(call['TemplateBody'])
            self.assertEqual(sum(r['Type'] == 'AWS::EC2::Instance' for r in doc['Resources'].values()), 7)
            self.assertEqual(doc['Outputs']['Worker1Id']['Value'], 'existing-server')
            self.assertEqual(json.loads((root/'deployment.json').read_text())['stack_id'], 'owned-cluster-arn')
            cf.update_stack.assert_not_called()

    def test_ambiguous_submission_never_automatically_retries(self):
        with tempfile.TemporaryDirectory() as folder:
            root, p = self.fixture(folder)
            cf, client = self.clients()
            cf.create_stack.side_effect = TimeoutError('unknown outcome')
            with patch.object(host, 'cluster_context', return_value=(root, p, client)), \
                 patch.object(host, 'prelaunch_checks'):
                with self.assertRaises(TimeoutError): host.launch(root)
                host.launch(root)
            cf.create_stack.assert_called_once()
            self.assertEqual(json.loads((root/'deployment.json').read_text())['state'], 'submitting')

    def test_foreign_stack_and_changed_template_stop_before_create(self):
        with tempfile.TemporaryDirectory() as folder:
            root, p = self.fixture(folder)
            cf, client = self.clients()
            cf.describe_stacks.side_effect = None
            cf.describe_stacks.return_value = {'Stacks': [{'StackId': 'foreign', 'Tags': []}]}
            with patch.object(host, 'cluster_context', return_value=(root, p, client)):
                with self.assertRaisesRegex(ValueError, 'ownership'): host.launch(root)
                doc = template(p)
                doc['Resources']['StageIngress']['Properties']['CidrIp'] = '0.0.0.0/0'
                (root/'template.json').write_text(json.dumps(doc))
                with self.assertRaisesRegex(ValueError, 'template differs'): host.launch(root)
            cf.create_stack.assert_not_called()
            self.assertFalse((root/'deployment.json').exists())

    def test_existing_matching_stack_is_adopted_without_create(self):
        with tempfile.TemporaryDirectory() as folder:
            root, p = self.fixture(folder)
            cf, client = self.clients()
            cf.describe_stacks.side_effect = None
            cf.describe_stacks.return_value = {'Stacks': [{'StackId': 'owned', 'StackStatus': 'CREATE_IN_PROGRESS',
                'Tags': [{'Key': 'sebs.sql.cluster.owner', 'Value': p['owner']}]}]}
            cf.get_template.return_value = {'TemplateBody': template(p)}
            with patch.object(host, 'cluster_context', return_value=(root, p, client)), \
                 patch.object(host, 'prelaunch_checks') as checks:
                self.assertEqual(host.launch(root)['state'], 'existing')
            checks.assert_not_called()
            cf.create_stack.assert_not_called()

    def test_quota_snapshot_rechecks_live_vcpu_headroom(self):
        ec2, quotas = Mock(), Mock()
        ec2.get_paginator.return_value.paginate.return_value = [{'Reservations': [{'Instances': [
            {'InstanceType': 'm7i-flex.large'}, {'InstanceType': 'm7i-flex.large'}]}]}]
        ec2.describe_instance_types.return_value = {'InstanceTypes': [
            {'InstanceType': 'm7i-flex.large', 'VCpuInfo': {'DefaultVCpus': 2}}]}
        quotas.get_service_quota.return_value = {'Quota': {'Value': 32}}
        clients = {'ec2': ec2, 'service-quotas': quotas}
        result = host.quota_snapshot(clients.__getitem__, 14)
        self.assertEqual(result['conservative_active_vcpus'], 4)
        self.assertTrue(result['quota_headroom'])
        quotas.get_service_quota.return_value = {'Quota': {'Value': 16}}
        self.assertFalse(host.quota_snapshot(clients.__getitem__, 14)['quota_headroom'])

    def test_bootstrap_check_ready_or_pending_never_submits_queries(self):
        with tempfile.TemporaryDirectory() as folder:
            root, p = self.fixture(folder)
            (root/'bootstrap-probes.json').write_text(json.dumps({'command_id': 'probe', 'submitted_unix': 0}))
            ssm = Mock()
            ssm.get_command_invocation.return_value = {'Status': 'Success', 'StandardOutputContent': 'BOOTSTRAP_READY\n'}
            ids = ['i-' + str(n) for n in range(8)]
            host.check_bootstrap(root, p, lambda name: ssm, ids)
            self.assertTrue(json.loads((root/'bootstrap-status.json').read_text())['all_ready'])
            ssm.send_command.assert_not_called()
            ssm.get_command_invocation.return_value = {'Status': 'Pending'}
            host.check_bootstrap(root, p, lambda name: ssm, ids)
            ssm.send_command.assert_not_called()
            ssm.get_command_invocation.return_value = {'Status': 'Success', 'StandardOutputContent': 'BOOTSTRAP_NOT_READY\n'}
            ssm.send_command.return_value = {'Command': {'CommandId': 'new-probe'}}
            host.check_bootstrap(root, p, lambda name: ssm, ids)
            script = ssm.send_command.call_args.kwargs['Parameters']['commands'][0]
            self.assertEqual(subprocess.run(['bash', '-n'], input=script, text=True, capture_output=True).returncode, 0)
            self.assertNotIn('handler(', script)
            self.assertNotIn('curl', script)
            self.assertIn('docker image inspect', script)


if __name__ == '__main__':unittest.main()

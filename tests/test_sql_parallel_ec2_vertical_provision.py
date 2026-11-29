"""The larger-VM stack creates one instance and preserves all shared resources."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
from botocore.exceptions import ConnectionClosedError
from evaluation.sql import parallel_ec2_vertical_provision as host
from tests import test_sql_parallel_ec2_scale_launch as fixtures


def plan():
    p=fixtures.plan();p.update(instance_type='m7i-flex.4xlarge',vcpus=16,host_memory_mib=65536,
                              stack_name='owned-vertical',owner='c'*32,cluster_owner='a'*32)
    return p


class ProvisionTests(unittest.TestCase):
    def test_one_vm_reuses_role_and_private_network(self):
        p=plan();original=copy.deepcopy(p);document=host.template(p)
        self.assertEqual(p,original)
        self.assertEqual(set(document['Resources']),{'Server'})
        server=document['Resources']['Server'];props=server['Properties']
        self.assertEqual(server['Type'],'AWS::EC2::Instance')
        self.assertNotIn('DependsOn',server)
        self.assertEqual(props['InstanceType'],'m7i-flex.4xlarge')
        self.assertEqual(props['IamInstanceProfile'],'owned-profile')
        self.assertEqual(props['NetworkInterfaces'][0]['GroupSet'],['sg-server'])
        self.assertEqual(props['BlockDeviceMappings'][0]['Ebs']['VolumeSize'],30)
        self.assertEqual(set(document['Outputs']),{'InstanceId','ServerIp'})
        p['vcpus']=32
        with self.assertRaises(ValueError):host.template(p)

    def test_ownership_and_template_drift_stop(self):
        p=plan();cf=Mock()
        cf.describe_stacks.return_value={'Stacks':[{'StackId':'vertical','Tags':[]}]}
        with self.assertRaisesRegex(ValueError,'ownership'):host.owned_stack(cf,p)
        cf.describe_stacks.return_value['Stacks'][0]['Tags']=[{'Key':'sebs.sql.vertical.owner','Value':p['owner']}]
        cf.get_template.return_value={'TemplateBody':host.template(p)}
        self.assertEqual(host.owned_stack(cf,p)['StackId'],'vertical')
        cf.get_template.return_value['TemplateBody']['Resources']['Server']['Properties']['InstanceType']='other'
        with self.assertRaisesRegex(ValueError,'template'):host.owned_stack(cf,p)

    def test_unknown_create_outcome_cannot_trigger_a_second_launch(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);scale=root/'scale';scale.mkdir();out=root/'vertical';out.mkdir();p=plan()
            (scale/'plan.json').write_text('{"parent_dir":"parent"}')
            (out/'package.zip').write_bytes(b'frozen')
            p['package_sha256']=hashlib.sha256(b'frozen').hexdigest()
            (out/'template.json').write_text(json.dumps(host.template(p)))
            clients={name:Mock() for name in ('cloudformation','ec2','iam')}
            cf,ec2,iam=[clients[k] for k in ('cloudformation','ec2','iam')]
            cf.create_stack.side_effect=TimeoutError('unknown outcome')
            # A failed read-only validation can retry before the single mutation.
            cf.validate_template.side_effect=[ConnectionClosedError(endpoint_url='https://fixture.invalid'),{}]
            ec2.describe_instance_types.return_value={'InstanceTypes':[{'VCpuInfo':{'DefaultVCpus':16},'MemoryInfo':{'SizeInMiB':65536}}]}
            ec2.describe_instance_type_offerings.return_value={'InstanceTypeOfferings':[{}]}
            ec2.describe_images.return_value={'Images':[{'State':'available'}]}
            ec2.describe_instances.return_value={'Reservations':[{'Instances':[{'State':{'Name':'running'},'VpcId':p['vpc_id']}]}]}
            iam.get_instance_profile.return_value={'InstanceProfile':{'Roles':[{'RoleName':p['role_name']}]}}
            with patch.object(host,'context',return_value=(p,clients.__getitem__)), \
                 patch.object(host,'owned_stack',return_value=None),patch.object(host,'require_previous_runs'), \
                 patch.object(host,'require_idle'),patch.object(host,'quota_snapshot',return_value={'quota_headroom':True}), \
                 patch.object(host,'public_route',return_value=True), \
                 patch.object(host,'account_plan',return_value={'accountPlanType':'PAID'}):
                with self.assertRaises(TimeoutError):host.launch(scale,out)
                host.launch(scale,out)
            self.assertEqual(cf.validate_template.call_count,2)
            cf.create_stack.assert_called_once();cf.update_stack.assert_not_called()
            self.assertEqual(set(json.loads(cf.create_stack.call_args.kwargs['TemplateBody'])['Resources']),{'Server'})
            self.assertNotIn('Capabilities',cf.create_stack.call_args.kwargs)
            self.assertEqual(json.loads((out/'deployment.json').read_text())['state'],'submitting')


if __name__=='__main__':unittest.main()

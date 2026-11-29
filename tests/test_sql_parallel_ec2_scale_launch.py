"""The scaling extension owns only new VMs and never replaces parent resources."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from botocore.exceptions import ClientError
from evaluation.sql import parallel_ec2_scale as host
from tests import test_sql_parallel_ec2_cluster as fixtures


def plan():
    p=fixtures.plan()
    p.update(extension_owner='b'*32,stack_name='owned-extension',max_workers=32,new_vms=24,
             reused_workers=[{'worker':i,'instance_id':'i-'+str(i),'ip':'10.0.0.'+str(i)} for i in range(1,9)],
             artifact_bucket='owned-artifacts',driver_id='driver',vpc_id='vpc',region='us-east-1',
             zone='us-east-1a',foundation_dir='foundation',package_sha256=hashlib.sha256(b'frozen').hexdigest())
    p['reused_workers'][0]['instance_id']=p['server_id']
    return p


class ExtensionTests(unittest.TestCase):
    def test_only_twenty_four_instances_no_iam_or_network_mutations(self):
        p=plan();before=copy.deepcopy(p);document=host.extension_template(p)
        self.assertEqual(p,before)
        self.assertEqual(set(document['Resources']),{'Worker'+str(i) for i in range(9,33)})
        self.assertEqual(len(document['Outputs']),64)
        for resource in document['Resources'].values():
            self.assertEqual(resource['Type'],'AWS::EC2::Instance')
            self.assertNotIn('DependsOn',resource)
            props=resource['Properties']
            self.assertEqual(props['InstanceType'],'m7i-flex.large')
            self.assertEqual(props['IamInstanceProfile'],'owned-profile')
            self.assertEqual(props['NetworkInterfaces'][0]['GroupSet'],['sg-server'])
            self.assertTrue(props['BlockDeviceMappings'][0]['Ebs']['DeleteOnTermination'])
        for item in p['reused_workers']:
            self.assertEqual(document['Outputs']['Worker'+str(item['worker'])+'Id']['Value'],item['instance_id'])
        p['reused_workers'][1]['instance_id']=p['reused_workers'][0]['instance_id']
        with self.assertRaises(ValueError):host.extension_template(p)

    def test_owned_stack_rejects_foreign_identity_and_template(self):
        cf=Mock();p=plan()
        cf.describe_stacks.return_value={'Stacks':[{'StackId':'stack','Tags':[]}]}
        with self.assertRaisesRegex(ValueError,'ownership'):host.extension_stack(cf,p)
        cf.describe_stacks.return_value['Stacks'][0]['Tags']=[
            {'Key':'sebs.sql.scale.owner','Value':p['extension_owner']},
            {'Key':'sebs.sql.cluster.owner','Value':p['owner']}]
        cf.get_template.return_value={'TemplateBody':host.extension_template(p)}
        self.assertEqual(host.extension_stack(cf,p)['StackId'],'stack')
        cf.get_template.return_value['TemplateBody']['Resources'].pop('Worker32')
        with self.assertRaisesRegex(ValueError,'template'):host.extension_stack(cf,p)

    def test_ambiguous_create_is_not_retried_or_converted_to_update(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);parent=root/'parent';parent.mkdir();out=root/'scale';out.mkdir();p=plan()
            (out/'package.zip').write_bytes(b'frozen')
            (out/'template.json').write_text(json.dumps(host.extension_template(p)))
            cf,ec2,s3=Mock(),Mock(),Mock()
            cf.create_stack.side_effect=TimeoutError('unknown outcome')
            ec2.describe_instances.return_value={'Reservations':[{'Instances':[
                {'InstanceId':identifier,'State':{'Name':'running'},'InstanceType':p['instance_type'],
                 'VpcId':p['vpc_id'],'Architecture':'x86_64',
                 'IamInstanceProfile':{'Arn':'arn:profile/'+p['instance_profile']}}
                for identifier in [r['instance_id'] for r in p['reused_workers']]+[p['driver_id']]]}]}
            ec2.describe_images.return_value={'Images':[{'State':'available'}]}
            ec2.describe_instance_type_offerings.return_value={'InstanceTypeOfferings':[{}]}
            client={'cloudformation':cf,'ec2':ec2,'s3':s3}.__getitem__
            with patch.object(host,'extension_context',return_value=(p,client)), \
                 patch.object(host,'extension_stack',return_value=None), \
                 patch.object(host,'require_idle'),patch.object(host,'require_previous_runs'), \
                 patch.object(host,'quota_snapshot',return_value={'quota_headroom':True}), \
                 patch.object(host,'public_route',return_value=True):
                with self.assertRaises(TimeoutError):host.launch(parent,out)
                host.launch(parent,out)
            cf.create_stack.assert_called_once();cf.update_stack.assert_not_called()
            self.assertNotIn('Capabilities',cf.create_stack.call_args.kwargs)
            self.assertEqual(json.loads((out/'deployment.json').read_text())['state'],'submitting')
            s3.put_object.assert_not_called()


if __name__=='__main__':unittest.main()

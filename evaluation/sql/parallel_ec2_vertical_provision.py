"""Provision one owned larger VM; retain the existing driver and worker pools."""
import copy
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import shutil
import uuid

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_vertical import profiles,account_plan,eligible_for_account,candidate
from evaluation.sql.parallel_ec2_cluster import template as cluster_template,canonical_sha,quota_snapshot,public_route,check_bootstrap
from evaluation.sql.parallel_ec2_scale import extension_context,extension_stack
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_ec2_cluster_s3 import control_read


def template(plan):
    kind,memory=candidate(plan['vcpus'])
    if plan['instance_type']!=kind or plan['host_memory_mib']!=memory:
        raise ValueError('Expected the reviewed CPU/memory candidate')
    resource=copy.deepcopy(cluster_template({**plan,'max_workers':8})['Resources']['Worker2'])
    resource.pop('DependsOn',None)
    resource['Properties']['Tags']=[{'Key':'Name','Value':plan['stack_name']},
                                   {'Key':'sebs.sql.vertical.owner','Value':plan['owner']}]
    return {'AWSTemplateFormatVersion':'2010-09-09',
            'Description':'One larger native DuckDB query VM reusing the owned SeBS instance profile and private network',
            'Resources':{'Server':resource},'Outputs':{'InstanceId':{'Value':{'Ref':'Server'}},
                    'ServerIp':{'Value':{'Fn::GetAtt':['Server','PrivateIp']}}}}


def prepare(scale,output):
    scale,output=Path(scale),Path(output)
    if (output/'plan.json').exists():
        plan=read(output/'plan.json')
        if (plan['scale_plan_sha256']!=hashlib.sha256((scale/'plan.json').read_bytes()).hexdigest()
                or canonical_sha(read(output/'template.json'))!=canonical_sha(template(plan))):
            raise ValueError('Frozen larger-VM plan or template changed')
        return plan
    preflight=read(output/'preflight.json');parent=read(scale/'plan.json')
    if (not preflight['ready_to_plan_launch'] or preflight['account']!=parent['account']
            or preflight['region']!=parent['region'] or preflight['package_sha256']!=parent['package_sha256']
            or preflight['input_objects']!=parent['input_objects']
            or preflight['profiles']!=profiles(parent['allocation'],preflight['vcpus'])):
        raise ValueError('Require the matching successful larger-VM preflight')
    if hashlib.sha256((scale/'package.zip').read_bytes()).hexdigest()!=parent['package_sha256']:
        raise ValueError('Frozen package changed')
    owner=uuid.uuid4().hex
    plan={**copy.deepcopy(parent),'cluster_owner':parent['owner'],'owner':owner,
          'stack_name':'sebs-sql-vertical-'+owner[:12],'scale_dir':str(scale),
          'scale_plan_sha256':hashlib.sha256((scale/'plan.json').read_bytes()).hexdigest(),
          'preflight_sha256':hashlib.sha256((output/'preflight.json').read_bytes()).hexdigest(),
          'instance_type':preflight['instance_type'],'vcpus':preflight['vcpus'],'host_memory_mib':preflight['host_memory_mib'],
          'profiles':preflight['profiles'],'new_vms':1,
          'cleanup_order':'Remove the larger-VM service and this one-VM stack before the shared instance profile, network and foundation.',
          'notes':['One VM; no cluster worker replacements, new role policies or ingress rules.',
                   'Profiles keep the selected VM CPU quota fixed; memory and thread budgets are explicitly frozen in the preflight.']}
    save(output/'plan.json',plan);save(output/'template.json',template(plan))
    shutil.copyfile(scale/'package.zip',output/'package.zip')
    return plan


def context(scale,output,session=None):
    scale,output=Path(scale),Path(output)
    plan=prepare(scale,output)
    parent=read(scale/'plan.json')
    current,client=extension_context(Path(parent['parent_dir']),scale,session)
    stack=extension_stack(client('cloudformation'),current)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Owned scale stack is not ready')
    if (plan['account']!=current['account'] or plan['region']!=current['region']
            or plan['cluster_owner']!=current['owner']
            or plan['preflight_sha256']!=hashlib.sha256((output/'preflight.json').read_bytes()).hexdigest()):
        raise ValueError('Larger-VM ownership or preflight differs')
    return plan,client


def owned_stack(cf,plan):
    try:stacks=cf.describe_stacks(StackName=plan['stack_name'])['Stacks']
    except Exception as error:
        info=(getattr(error,'response',None) or {}).get('Error',{})
        if info.get('Code')=='ValidationError' and 'does not exist' in info.get('Message',''):return None
        raise
    if len(stacks)!=1:raise ValueError('Unexpected larger-VM stack lookup')
    stack=stacks[0]
    if {t['Key']:t['Value'] for t in stack.get('Tags',[])}.get('sebs.sql.vertical.owner')!=plan['owner']:
        raise ValueError('Larger-VM stack ownership differs')
    document=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
    if isinstance(document,str):document=json.loads(document)
    if canonical_sha(document)!=canonical_sha(template(plan)):raise ValueError('Remote larger-VM template differs')
    return stack


def launch(scale,output,session=None):
    scale,output=Path(scale),Path(output);receipt=output/'deployment.json'
    if receipt.exists():
        print('Larger-VM submission already recorded. Use status; do not resubmit.');return read(receipt)
    plan,client=context(scale,output,session)
    cf=client('cloudformation')
    if owned_stack(cf,plan) is not None:raise ValueError('Larger-VM stack exists without a local submission receipt; inspect it')
    require_previous_runs(scale,client,'main');require_idle(Path(plan['foundation_dir']),client)
    for directory in (scale,Path(read(scale/'plan.json')['parent_dir'])):
        for path in (directory/'s3-diagnostics').glob('*/status.json'):
            state=read(path)
            if state['state']!='complete' or state['valid']!=state['total']:raise ValueError('Request diagnostic unresolved')
    budget=quota_snapshot(client,plan['vcpus']);save(output/'launch-checks.json',budget)
    if not budget['quota_headroom']:raise ValueError('Fresh quota check has insufficient headroom')
    ec2=client('ec2')
    shape=ec2.describe_instance_types(InstanceTypes=[plan['instance_type']])['InstanceTypes'][0]
    if shape['VCpuInfo']['DefaultVCpus']!=plan['vcpus'] or shape['MemoryInfo']['SizeInMiB']!=plan['host_memory_mib']:
        raise ValueError('Candidate resource specification changed')
    if not eligible_for_account(shape,account_plan(client)):
        raise ValueError('Candidate is not Free Tier eligible and a Paid account plan was not verified; no launch submitted')
    offered=ec2.describe_instance_type_offerings(LocationType='availability-zone',Filters=[
        {'Name':'location','Values':[plan['zone']]},{'Name':'instance-type','Values':[plan['instance_type']]}])['InstanceTypeOfferings']
    images=ec2.describe_images(ImageIds=[plan['ami']])['Images']
    if not offered or len(images)!=1 or images[0]['State']!='available' or not public_route(ec2,plan['subnet_id'],plan['vpc_id']):
        raise ValueError('Candidate offering, AMI or bootstrap route is unavailable')
    driver=ec2.describe_instances(InstanceIds=[plan['driver_id']])['Reservations'][0]['Instances'][0]
    if driver['State']['Name']!='running' or driver['VpcId']!=plan['vpc_id']:raise ValueError('Existing driver is not ready')
    profile=client('iam').get_instance_profile(InstanceProfileName=plan['instance_profile'])['InstanceProfile']
    if [r['RoleName'] for r in profile['Roles']]!=[plan['role_name']]:raise ValueError('Existing role/profile differs')
    if hashlib.sha256((output/'package.zip').read_bytes()).hexdigest()!=plan['package_sha256']:
        raise ValueError('Frozen package changed')
    document=template(plan);body=json.dumps(document,separators=(',',':'))
    if canonical_sha(read(output/'template.json'))!=canonical_sha(document):raise ValueError('Frozen template differs')
    control_read(lambda:cf.validate_template(TemplateBody=body))
    intent={'state':'submitting','owner':plan['owner'],'template_sha256':canonical_sha(document),
            'client_request_token':plan['owner']+'-launch','submitted_at':datetime.now(timezone.utc).isoformat()}
    with receipt.open('x') as stream:json.dump(intent,stream,indent=2)
    print('Requesting one '+plan['instance_type']+' VM; AWS charges apply. Existing worker pools are retained.',flush=True)
    response=cf.create_stack(StackName=plan['stack_name'],TemplateBody=body,
        ClientRequestToken=intent['client_request_token'],Tags=[{'Key':'sebs.sql.vertical.owner','Value':plan['owner']}])
    intent.update(state='submitted',stack_id=response['StackId']);save(receipt,intent)
    print('Larger-VM stack submitted:',response['StackId'])
    print('Use status for provisioning/bootstrap. No SQL, IAM policy or network changes submitted.')
    return intent


def status(scale,output,session=None):
    output=Path(output)
    if not (output/'plan.json').exists():raise ValueError('No larger-VM plan recorded; launch first')
    plan,client=context(scale,output,session)
    stack=owned_stack(client('cloudformation'),plan)
    if stack is None:
        print('Larger-VM stack not found; inspect the saved submission before further action.');return
    print('Larger-VM stack:',stack['StackStatus'])
    if stack['StackStatus']!='CREATE_COMPLETE':return
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    save(output/'cloud-status.json',{'stack_id':stack['StackId'],'state':stack['StackStatus'],'outputs':outputs})
    target=outputs['InstanceId'];information=client('ssm').describe_instance_information(Filters=[{'Key':'InstanceIds','Values':[target]}])['InstanceInformationList']
    if not any(i['InstanceId']==target and i['PingStatus']=='Online' for i in information):
        print('Larger VM SSM is not Online yet; check again in about one minute.');return
    print('Larger VM:',target,'SSM Online')
    check_bootstrap(output,plan,client,[target])


def diagnose(scale,output,session=None):
    """Read only: collect deployment failures and stack resource disposition."""
    output=Path(output);plan,client=context(scale,output,session)
    cf=client('cloudformation');stack=owned_stack(cf,plan)
    if stack is None:raise ValueError('Recorded larger-VM stack is absent')
    failures=[]
    for page in cf.get_paginator('describe_stack_events').paginate(StackName=stack['StackId']):
        for event in page['StackEvents']:
            if event['ResourceStatus'].endswith('FAILED'):
                failures.append({k:str(event[k]) for k in ('Timestamp','LogicalResourceId','ResourceType',
                                                          'ResourceStatus','ResourceStatusReason') if k in event})
    resources=[]
    for page in cf.get_paginator('list_stack_resources').paginate(StackName=stack['StackId']):
        resources.extend({k:r[k] for k in ('LogicalResourceId','PhysicalResourceId','ResourceType','ResourceStatus') if k in r}
                         for r in page['StackResourceSummaries'])
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'stack_id':stack['StackId'],
            'state':stack['StackStatus'],'failures':failures,'resources':resources,
            'scope':'Read-only CloudFormation failure and resource-status evidence; no retry, deletion or query submission'}
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    save(output/'diagnostics'/(stamp+'.json'),report);save(output/'failure-diagnostic.json',report)
    print('Larger-VM stack:',report['state'])
    for event in reversed(failures):
        print(event.get('LogicalResourceId'),event.get('ResourceStatus'),event.get('ResourceStatusReason','No reason supplied'))
    print('Stack resource states:')
    for resource in resources:
        print(resource.get('LogicalResourceId'),resource.get('PhysicalResourceId','No physical ID'),resource['ResourceStatus'])
    print('Saved:',output/'failure-diagnostic.json')
    print('Read-only inspection. No SQL, resource changes, deletions or resubmissions.')
    return report

"""Guarded extension from eight to 32 physical EC2 workers; query runs are separate."""
import argparse
import copy
import json
import shutil
import uuid
from datetime import datetime, timezone
import hashlib
from pathlib import Path

from evaluation.sql.parallel_ec2 import read, save
from evaluation.sql.parallel_ec2_cluster import cluster_context, owned_stack, quota_snapshot, public_route, template as parent_template, canonical_sha, check_bootstrap
from evaluation.sql.parallel_ec2_cluster_replay import require_previous_runs
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_comparison_report import allocation_rates


def options(current_workers, active_vcpus, quota, worker_hour, driver_hour):
    if (type(current_workers) is not int or current_workers!=8 or active_vcpus<18
            or quota is None or worker_hour<=0 or driver_hour<=0):
        raise ValueError('Expected the existing eight-worker pool and known quota/rates')
    return [{'query_worker_vms':n,'additional_vms':n-current_workers,'additional_vcpus':2*(n-current_workers),
             'study_vcpus_including_driver':2*n+2,'regional_estimate_after':active_vcpus+2*(n-current_workers),
             'quota_headroom':active_vcpus+2*(n-current_workers)<=quota,
             'worker_pool_usd_per_hour':n*worker_hour,'with_shared_driver_usd_per_hour':n*worker_hour+driver_hour}
            for n in (16,32)]


def preflight(directory, output, prices, session=None):
    directory,plan,client=cluster_context(directory,session)
    if plan['max_workers']!=8:raise ValueError('Expected the completed eight-worker study')
    stack=owned_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus'] not in ('CREATE_COMPLETE','UPDATE_COMPLETE'):
        raise ValueError('Existing owned cluster is not ready')
    require_idle(Path(plan['foundation_dir']),client)
    require_previous_runs(directory,client,'main')
    for path in (directory/'s3-diagnostics').glob('*/status.json'):
        state=read(path)
        if state['state']!='complete' or state['valid']!=state['total']:
            raise ValueError('Request diagnostic is unresolved: '+str(path))
    if hashlib.sha256((directory/'package.zip').read_bytes()).hexdigest()!=plan['package_sha256']:
        raise ValueError('Frozen package changed')
    output_values={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    ids=[output_values['Worker'+str(i)+'Id'] for i in range(1,9)]+[plan['driver_id']]
    if len(set(ids))!=9 or ids[0]!=plan['server_id']:raise ValueError('Worker/driver identities differ')
    ec2=client('ec2')
    instances={i['InstanceId']:i for r in ec2.describe_instances(InstanceIds=ids)['Reservations'] for i in r['Instances']}
    for instance_id in ids:
        instance=instances[instance_id]
        if (instance['State']['Name']!='running' or instance['InstanceType']!=plan['instance_type']
                or instance['VpcId']!=plan['vpc_id'] or instance['Architecture']!='x86_64'):
            raise ValueError('Existing instance allocation changed: '+instance_id)
    shape=ec2.describe_instance_types(InstanceTypes=[plan['instance_type']])['InstanceTypes'][0]
    if shape['VCpuInfo']['DefaultVCpus']!=2 or shape['MemoryInfo']['SizeInMiB']!=8192:
        raise ValueError('Expected two-vCPU/8-GiB workers')
    inventory=read(prices/'inventory.json')
    if inventory['account']!=plan['account'] or inventory['region']!=plan['region']:
        raise ValueError('Saved allocation prices differ from study account/region')
    _,hourly=allocation_rates(prices,inventory)
    budget=quota_snapshot(client,48)
    candidates=options(8,budget['conservative_active_vcpus'],budget['regional_vcpu_quota'],
                       hourly['server']['subtotal'],hourly['driver']['subtotal'])
    offered=bool(ec2.describe_instance_type_offerings(LocationType='availability-zone',Filters=[
        {'Name':'location','Values':[plan['zone']]},{'Name':'instance-type','Values':[plan['instance_type']]}])['InstanceTypeOfferings'])
    image=ec2.describe_images(ImageIds=[plan['ami']])['Images']
    checks={'instance_type_offered':offered,'public_bootstrap_route':public_route(ec2,plan['subnet_id'],plan['vpc_id']),
            'original_ami_available':len(image)==1 and image[0]['State']=='available',
            'capacity_reserved':False,'resources_created':0,'benchmark_queries':0}
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'account':plan['account'],'region':plan['region'],
            'current_query_vms':8,'current_driver_vms':1,'current_study_vcpus':18,
            'existing_instance_ids':ids,'quota':budget,'candidates':candidates,'checks':checks,
            'pricing_evidence':str(prices),'note':'Saved list-rate allocation only; requests/storage retention/logging are separate. No resources requested.'}
    output.mkdir(parents=True,exist_ok=True)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    save(output/(stamp+'.json'),report);save(output/'preflight.json',report)
    print('Current study allocation: 8 query VMs + 1 driver = 18 vCPUs.')
    print('Applied regional quota:',budget['regional_vcpu_quota'],'estimated regional usage:',budget['conservative_active_vcpus'])
    for candidate in candidates:
        print(str(candidate['query_worker_vms'])+' physical workers:',
              'additional VMs='+str(candidate['additional_vms']),
              'study vCPUs='+str(candidate['study_vcpus_including_driver']),
              'quota headroom='+str(candidate['quota_headroom']),
              'allocation including driver=$'+format(candidate['with_shared_driver_usd_per_hour'],'.3f')+'/hour')
    print('Offering/route/AMI checks:',checks)
    print('Saved:',output/'preflight.json')
    print('Read-only AWS checks. No VMs, services, IAM/network changes or SQL queries submitted.')
    return report


def extension_template(plan):
    """Own only workers 9..32; retain fixed references to the existing eight."""
    reused=plan['reused_workers']
    if (plan['max_workers']!=32 or len(reused)!=8
            or [r['worker'] for r in reused]!=list(range(1,9))
            or len(set(r['instance_id'] for r in reused))!=8
            or reused[0]['instance_id']!=plan['server_id']):
        raise ValueError('Expected exactly eight reused workers and a 32-worker target')
    # Use the reviewed VM shape/bootstrap from the parent without duplicating its grants.
    base=parent_template({**plan,'max_workers':8})['Resources']['Worker2']
    resources={};outputs={}
    for item in reused:
        outputs['Worker'+str(item['worker'])+'Id']={'Value':item['instance_id']}
        outputs['Worker'+str(item['worker'])+'Ip']={'Value':item['ip']}
    for index in range(9,33):
        name='Worker'+str(index);resource=copy.deepcopy(base)
        resource.pop('DependsOn',None)
        resource['Properties']['Tags']=[
            {'Key':'Name','Value':plan['stack_name']+'-w'+str(index)},
            {'Key':'sebs.sql.cluster.owner','Value':plan['owner']},
            {'Key':'sebs.sql.scale.owner','Value':plan['extension_owner']}]
        resources[name]=resource
        outputs[name+'Id']={'Value':{'Ref':name}}
        outputs[name+'Ip']={'Value':{'Fn::GetAtt':[name,'PrivateIp']}}
    return {'AWSTemplateFormatVersion':'2010-09-09',
            'Description':'24 additional SQL workers; existing eight workers, role and network are retained in the parent stack',
            'Resources':resources,'Outputs':outputs}


def prepare(directory, output):
    directory,output=Path(directory),Path(output)
    if (output/'plan.json').exists():
        plan=read(output/'plan.json')
        if plan['parent_plan_sha256']!=hashlib.sha256((directory/'plan.json').read_bytes()).hexdigest():
            raise ValueError('Parent plan changed after extension was frozen')
        if canonical_sha(read(output/'template.json'))!=canonical_sha(extension_template(plan)):
            raise ValueError('Saved extension template changed')
        return plan
    original=read(directory/'plan.json');checks=read(output/'preflight.json')
    if (original['max_workers']!=8 or checks['account']!=original['account'] or checks['region']!=original['region']
            or not all(checks['checks'][key] for key in ('instance_type_offered','public_bootstrap_route','original_ami_available'))
            or not next(r for r in checks['candidates'] if r['query_worker_vms']==32)['quota_headroom']):
        raise ValueError('Require the successful 32-worker read-only preflight')
    state=read(directory/'cloud-status.json')
    if state['state']!='CREATE_COMPLETE':raise ValueError('Parent cluster snapshot is not ready')
    reused=[{'worker':i,'instance_id':state['outputs']['Worker'+str(i)+'Id'],
             'ip':state['outputs']['Worker'+str(i)+'Ip']} for i in range(1,9)]
    if [r['instance_id'] for r in reused]+[original['driver_id']]!=checks['existing_instance_ids']:
        raise ValueError('Preflight worker identities differ')
    package=directory/'package.zip'
    if hashlib.sha256(package.read_bytes()).hexdigest()!=original['package_sha256']:
        raise ValueError('Frozen package changed')
    owner=uuid.uuid4().hex
    plan={**copy.deepcopy(original),'extension_owner':owner,'stack_name':'sebs-sql-ec2-scale-'+owner[:12],
          'parent_dir':str(directory),'parent_stack_id':state['stack_id'],
          'parent_plan_sha256':hashlib.sha256((directory/'plan.json').read_bytes()).hexdigest(),
          'parent_template_sha256':canonical_sha(read(directory/'template.json')),
          'max_workers':32,'worker_counts':[1,2,4,8,16,32],'new_vms':24,'reused_workers':reused,
          'cleanup_order':'Remove extension worker services and this 24-VM stack before the parent seven-VM cluster and shared foundation.',
          'notes':['Physical scaling extension; original eight-worker results and resources are preserved.',
                   'Existing stage-access policy, instance profile and private ingress are reused from the parent stack.',
                   'No benchmark queries are part of provisioning or bootstrap.']}
    output.mkdir(parents=True,exist_ok=True)
    save(output/'plan.json',plan);save(output/'template.json',extension_template(plan))
    shutil.copyfile(package,output/'package.zip')
    return plan


def extension_stack(cf,plan):
    try:stacks=cf.describe_stacks(StackName=plan['stack_name'])['Stacks']
    except Exception as error:
        info=getattr(error,'response',{}).get('Error',{})
        if info.get('Code')=='ValidationError' and 'does not exist' in info.get('Message',''):return None
        raise
    if len(stacks)!=1:raise ValueError('Unexpected extension stack lookup')
    stack=stacks[0]
    tags={t['Key']:t['Value'] for t in stack.get('Tags',[])}
    if tags.get('sebs.sql.scale.owner')!=plan['extension_owner'] or tags.get('sebs.sql.cluster.owner')!=plan['owner']:
        raise ValueError('Extension stack ownership differs')
    document=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
    if isinstance(document,str):document=json.loads(document)
    if canonical_sha(document)!=canonical_sha(extension_template(plan)):
        raise ValueError('Remote extension template differs')
    return stack


def extension_context(directory,output,session=None):
    directory,parent,client=cluster_context(directory,session)
    plan=prepare(directory,output)
    if (plan['parent_plan_sha256']!=hashlib.sha256((directory/'plan.json').read_bytes()).hexdigest()
            or canonical_sha(read(directory/'template.json'))!=plan['parent_template_sha256']):
        raise ValueError('Parent study changed')
    stack=owned_stack(client('cloudformation'),parent)
    if not stack or stack['StackId']!=plan['parent_stack_id'] or stack['StackStatus']!='CREATE_COMPLETE':
        raise ValueError('Owned parent cluster is not ready')
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    if any(outputs['Worker'+str(r['worker'])+'Id']!=r['instance_id'] or
           outputs['Worker'+str(r['worker'])+'Ip']!=r['ip'] for r in plan['reused_workers']):
        raise ValueError('Existing parent worker identities changed')
    return plan,client


def launch(directory,output,session=None):
    directory,output=Path(directory),Path(output)
    receipt=output/'deployment.json'
    if receipt.exists():
        print('Extension submission already recorded. Use status; do not resubmit.');return read(receipt)
    plan,client=extension_context(directory,output,session)
    cf=client('cloudformation')
    existing=extension_stack(cf,plan)
    if existing is not None:
        raise ValueError('An extension already exists without a local submission receipt; inspect before proceeding')
    require_idle(Path(plan['foundation_dir']),client)
    require_previous_runs(directory,client,'main')
    for path in (directory/'s3-diagnostics').glob('*/status.json'):
        state=read(path)
        if state['state']!='complete' or state['valid']!=state['total']:
            raise ValueError('Parent S3 diagnostic is unresolved')
    budget=quota_snapshot(client,48);save(output/'launch-checks.json',budget)
    if not budget['quota_headroom']:raise ValueError('Fresh quota check has insufficient headroom')
    ec2=client('ec2')
    ids=[r['instance_id'] for r in plan['reused_workers']]+[plan['driver_id']]
    instances={i['InstanceId']:i for r in ec2.describe_instances(InstanceIds=ids)['Reservations'] for i in r['Instances']}
    if set(instances)!=set(ids) or any(i['State']['Name']!='running' or i['InstanceType']!=plan['instance_type']
            or i['VpcId']!=plan['vpc_id'] or i['Architecture']!='x86_64' or
            i['IamInstanceProfile']['Arn'].split('/')[-1]!=plan['instance_profile'] for i in instances.values()):
        raise ValueError('Existing instance state/allocation/profile changed')
    image=ec2.describe_images(ImageIds=[plan['ami']])['Images']
    offered=ec2.describe_instance_type_offerings(LocationType='availability-zone',Filters=[
        {'Name':'location','Values':[plan['zone']]},{'Name':'instance-type','Values':[plan['instance_type']]}])['InstanceTypeOfferings']
    if not offered or len(image)!=1 or image[0]['State']!='available' or not public_route(ec2,plan['subnet_id'],plan['vpc_id']):
        raise ValueError('Offering, AMI or bootstrap route is unavailable')
    if hashlib.sha256((output/'package.zip').read_bytes()).hexdigest()!=plan['package_sha256']:
        raise ValueError('Extension package changed')
    document=extension_template(plan)
    if canonical_sha(read(output/'template.json'))!=canonical_sha(document):raise ValueError('Frozen template differs')
    body=json.dumps(document,separators=(',',':'))
    if len(body.encode())>51200:raise ValueError('Extension template exceeds the inline CloudFormation limit')
    cf.validate_template(TemplateBody=body)
    token=plan['extension_owner']+'-launch'
    intent={'state':'submitting','extension_owner':plan['extension_owner'],'client_request_token':token,
            'template_sha256':canonical_sha(document),'new_vms':24,
            'submitted_at':datetime.now(timezone.utc).isoformat()}
    with receipt.open('x') as stream:json.dump(intent,stream,indent=2)
    print('Requesting 24 additional m7i-flex.large VMs; AWS charges apply. Existing eight VMs are retained.',flush=True)
    response=cf.create_stack(StackName=plan['stack_name'],TemplateBody=body,ClientRequestToken=token,
        Tags=[{'Key':'sebs.sql.scale.owner','Value':plan['extension_owner']},
              {'Key':'sebs.sql.cluster.owner','Value':plan['owner']}])
    intent.update(state='submitted',stack_id=response['StackId']);save(receipt,intent)
    print('Extension stack submitted:',response['StackId'])
    print('Use status for provisioning/bootstrap. No SQL submitted; no IAM or network rules created.')
    return intent


def status(directory,output,session=None):
    output=Path(output)
    if not (output/'plan.json').exists():raise ValueError('No extension plan recorded; launch first')
    plan,client=extension_context(directory,output,session)
    stack=extension_stack(client('cloudformation'),plan)
    if stack is None:
        print('Extension stack not found; inspect the saved submission before any further action.');return
    print('Extension stack:',stack['StackStatus'])
    if stack['StackStatus']!='CREATE_COMPLETE':return
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    ids=[outputs['Worker'+str(i)+'Id'] for i in range(1,33)]
    if len(set(ids))!=32:raise ValueError('Expected 32 distinct physical workers')
    save(output/'cloud-status.json',{'stack_id':stack['StackId'],'state':stack['StackStatus'],'outputs':outputs})
    online={}
    for page in client('ssm').get_paginator('describe_instance_information').paginate(
            Filters=[{'Key':'InstanceIds','Values':ids}]):
        online.update({r['InstanceId']:r['PingStatus'] for r in page['InstanceInformationList']})
    pending=[i for i,instance_id in enumerate(ids,1) if online.get(instance_id)!='Online']
    print('SSM Online:',32-len(pending),'/ 32 physical workers')
    if pending:
        print('Pending worker numbers:',pending,'; check again in about one minute.');return
    check_bootstrap(output,plan,client,ids)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('command',choices=['preflight','launch','status','install','install-status','start','run-status','collect','summarize'])
    p.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-cluster'))
    p.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-scale'))
    p.add_argument('--prices',type=Path,default=Path('results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z'))
    p.add_argument('--run-id',default='scaling-32-01')
    p.add_argument('--workers',type=int,nargs='+',default=[8,16,32])
    p.add_argument('--repetitions',type=int,default=3)
    a=p.parse_args()
    if a.command=='preflight':preflight(a.state_dir,a.output_dir,a.prices)
    elif a.command=='launch':launch(a.state_dir,a.output_dir)
    elif a.command=='status':status(a.state_dir,a.output_dir)
    elif a.command in ('install','install-status'):
        from evaluation.sql.parallel_ec2_scale_install import install,install_status
        if a.command=='install':install(a.output_dir)
        else:install_status(a.output_dir)
    else:
        from evaluation.sql.parallel_ec2_scale_replay import start,run_status,collect,summarize
        if a.command=='start':start(a.output_dir,a.run_id,workers=a.workers,repetitions=a.repetitions)
        elif a.command=='run-status':run_status(a.output_dir,a.run_id)
        elif a.command=='collect':collect(a.output_dir,a.run_id)
        else:summarize(a.output_dir,a.run_id)


if __name__=='__main__':main()

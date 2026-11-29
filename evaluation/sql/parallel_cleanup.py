"""Owned SQL-evaluation cleanup: stop expensive compute first, preserve local evidence."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_cluster_s3 import control_read


def local_evidence(report):
    report=Path(report);data=read(report);sources={}
    def walk(value):
        if isinstance(value,dict):
            if isinstance(value.get('path'),str) and isinstance(value.get('sha256'),str):sources[value['path']]=value['sha256']
            for child in value.values():walk(child)
        elif isinstance(value,list):
            for child in value:walk(child)
    walk(data)
    if len(data['rows'])!=72 or any(r['diagnostic_s3_usd_per_query'] is None for r in data['rows']):
        raise ValueError('Complete 72-configuration local cost evidence is required')
    for name,sha in sources.items():
        if hashlib.sha256(Path(name).read_bytes()).hexdigest()!=sha:raise ValueError('Local evidence changed: '+name)
    return {'report':str(report),'sha256':hashlib.sha256(report.read_bytes()).hexdigest(),'verified_sources':len(sources)}


def manifest():
    foundation=Path('results/sql-aws-overhead');root=read(foundation/'deployment-plan.json')
    shared=read(Path('results/sql-parallel-aws-ec2/preflight.json'))
    stacks=[];instances={}
    def add(directory,tag,owner,expected,priority):
        directory=Path(directory)
        stack_id=(read(directory/'stack.json')['id'] if directory==foundation else read(directory/'deployment.json')['stack_id'])
        if not stack_id.startswith('arn:aws:cloudformation:'+root['region']+':'+root['account']+':stack/'):
            raise ValueError('Stack account/region differs from the owned experiment')
        stacks.append({'directory':str(directory),'stack_id':stack_id,'owner_tag':tag,'owner':owner,
                       'expected_instance_ids':expected,'delete_priority':priority})
        for instance in expected:
            if instance in instances:raise ValueError('Repeated instance ownership')
            instances[instance]=stack_id
    add(foundation,'sebs.diagnostic.owner',root['owner'],[shared['resources']['Server'],shared['resources']['Driver']],3)
    parent=Path('results/sql-parallel-aws-ec2-cluster');plan=read(parent/'plan.json');outputs=read(parent/'cloud-status.json')['outputs']
    add(parent,'sebs.sql.cluster.owner',plan['owner'],[outputs['Worker'+str(i)+'Id'] for i in range(2,9)],2)
    scale=Path('results/sql-parallel-aws-ec2-scale');plan=read(scale/'plan.json');outputs=read(scale/'cloud-status.json')['outputs']
    add(scale,'sebs.sql.scale.owner',plan['extension_owner'],[outputs['Worker'+str(i)+'Id'] for i in range(9,33)],1)
    for name in ['sql-parallel-aws-ec2-vertical','sql-parallel-aws-ec2-vertical-paid','sql-parallel-aws-ec2-vertical-32']:
        directory=Path('results')/name;plan=read(directory/'plan.json')
        target=[] if not (directory/'cloud-status.json').exists() else [read(directory/'cloud-status.json')['outputs']['InstanceId']]
        add(directory,'sebs.sql.vertical.owner',plan['owner'],target,0)
    attachment=read(Path('results/sql-parallel-aws-ec2/native-sebs/attachment.json'))
    function=attachment['function']['name'];bucket=attachment['input']['bucket']['bucket']
    if attachment['account']!=root['account'] or function!='sebs_dbd40c54_710_python_3_12_x64' or bucket!='sebs-benchmarks-dbd40c54':
        raise ValueError('Native SQL deployment identity differs')
    if len(instances)!=35:raise ValueError('Expected 35 distinct owned EC2 instances')
    return {'account':root['account'],'region':root['region'],'stacks':stacks,'instances':instances,
            'native_function':function,'native_bucket':bucket,'artifact_bucket':root['bucket'],
            'diagnostic_function':root['function_name'],'foundation_resources':shared['resources'],
            'manual_policy':read(Path('results/sql-parallel-aws-ec2/install.json')),
            'shared_native_role':attachment['function']['role'],
            'local_evidence':local_evidence(Path('results/sql-parallel-aws-costs/complete-sf10/complete-cost-report.json'))}


def clients(data,session=None):
    import boto3
    from botocore.config import Config
    session=session or boto3.Session()
    config=Config(connect_timeout=10,read_timeout=30,retries={'total_max_attempts':1})
    cached={}
    def client(name):
        if name not in cached:cached[name]=session.client(name,region_name=data['region'],config=config)
        return cached[name]
    if control_read(lambda:client('sts').get_caller_identity())['Account']!=data['account']:
        raise ValueError('AWS account differs; no cleanup allowed')
    return client


def owned_stacks(data,client):
    snapshots=[]
    for item in data['stacks']:
        try:stack=control_read(lambda:client('cloudformation').describe_stacks(StackName=item['stack_id']))['Stacks'][0]
        except Exception as error:
            details=(getattr(error,'response',None) or {}).get('Error',{})
            if details.get('Code')=='ValidationError' and 'does not exist' in details.get('Message',''):
                snapshots.append({**item,'state':'absent'});continue
            raise
        if {r['Key']:r['Value'] for r in stack.get('Tags',[])}.get(item['owner_tag'])!=item['owner']:
            raise ValueError('Stack ownership differs: '+item['stack_id'])
        snapshots.append({**item,'state':stack['StackStatus']})
    return snapshots


def instance_inventory(data,ec2):
    ids=list(data['instances'])
    try:response=control_read(lambda:ec2.describe_instances(InstanceIds=ids))
    except Exception as error:
        if (getattr(error,'response',None) or {}).get('Error',{}).get('Code')!='InvalidInstanceID.NotFound':raise
        response={'Reservations':[]}
        for instance in ids:
            try:response['Reservations'].extend(control_read(lambda:ec2.describe_instances(InstanceIds=[instance]))['Reservations'])
            except Exception as single:
                if (getattr(single,'response',None) or {}).get('Error',{}).get('Code')!='InvalidInstanceID.NotFound':raise
    found={i['InstanceId']:i for r in response['Reservations'] for i in r['Instances']}
    for instance in found.values():
        if instance['InstanceId'] not in data['instances']:raise ValueError('Unexpected instance in cleanup inventory')
        tags={t['Key']:t['Value'] for t in instance.get('Tags',[])}
        if instance['State']['Name']!='terminated' and tags.get('aws:cloudformation:stack-id')!=data['instances'][instance['InstanceId']]:
            raise ValueError('EC2 stack ownership differs: '+instance['InstanceId'])
    return found


def stop_compute(output,apply=False,session=None):
    output=Path(output);data=manifest();client=clients(data,session)
    stacks=owned_stacks(data,client);instances=instance_inventory(data,client('ec2'))
    output.mkdir(parents=True,exist_ok=True)
    save(output/'manifest.json',data)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    save(output/(stamp+'-before-stop.json'),{'stacks':stacks,'instances':instances})
    running=[key for key,item in instances.items() if item['State']['Name']=='running']
    print('Owned EC2 instances:',len(data['instances']),'currently running:',len(running))
    print('Local evidence verified:',data['local_evidence']['verified_sources'],'source hashes; 72 configurations.')
    if not apply:
        print('Preview only. Add --apply to stop these exact owned instances.');return
    if running:
        save(output/(stamp+'-stop-intent.json'),{'instance_ids':running,'state':'submitting'})
        result=client('ec2').stop_instances(InstanceIds=running)
        save(output/(stamp+'-stop-response.json'),result)
        print('Stop requested for',len(running),'owned instances, including both larger VMs and the driver.')
    else:print('No owned instances are running.')
    print('Stopping compute is the first step. Disks, stacks, buckets, functions and logs still require removal.')
    print('Saved:',output)


def status(output,session=None):
    output=Path(output);data=read(output/'manifest.json');client=clients(data,session)
    stacks=owned_stacks(data,client);instances=instance_inventory(data,client('ec2'))
    counts={}
    for item in instances.values():counts[item['State']['Name']]=counts.get(item['State']['Name'],0)+1
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'instance_states':counts,
            'all_compute_stopped':all(i['State']['Name'] in ('stopped','terminated') for i in instances.values()),
            'stacks':stacks,'note':'Stopped instances still have disks; cleanup is not yet complete.'}
    save(output/'compute-status.json',report)
    print('Instance states:',counts)
    print('All owned compute stopped or terminated:',report['all_compute_stopped'])
    print('Saved:',output/'compute-status.json')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['stop-compute','status','remove','verify'])
    parser.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-cleanup'))
    parser.add_argument('--apply',action='store_true')
    args=parser.parse_args()
    if args.command=='stop-compute':stop_compute(args.output_dir,args.apply)
    elif args.command=='status':status(args.output_dir)
    else:
        from evaluation.sql.parallel_cleanup_finish import remove,verify
        if args.command=='remove':remove(args.output_dir,args.apply)
        else:verify(args.output_dir)


if __name__=='__main__':main()

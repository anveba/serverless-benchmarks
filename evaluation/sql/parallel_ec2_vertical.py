"""Read-only planning for the larger single-VM native DuckDB comparison."""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_scale import extension_context,extension_stack
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs
from evaluation.sql.parallel_ec2_cluster import quota_snapshot,public_route
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.postgres_costs import price_queries,collect_prices
from evaluation.sql.postgres_cost_report import rate,MONTH_SECONDS


def candidate(vcpus):
    if type(vcpus) is not int or vcpus not in (16,32):raise ValueError('Use 16 or 32 vCPUs')
    return ('m7i-flex.4xlarge',65536) if vcpus==16 else ('m7i-flex.8xlarge',131072)


def profiles(allocation,vcpus=16):
    if (allocation['memory'],allocation['duckdb-memory-mb'],allocation['threads'])!=(3008,1536,2):
        raise ValueError('Expected the measured per-worker allocation')
    candidate(vcpus)
    if vcpus==32:
        return [{'name':'aggregate-eight-t'+str(n),'container_cpus':32,
                 'container_memory_mib':8*allocation['memory'],'duckdb_memory_mb':8*allocation['duckdb-memory-mb'],
                 'threads':n} for n in (2,4,8,16,32)]
    # CPU quota stays at 16 throughout. Only memory or DuckDB threads change between cases.
    return [{'name':'small-memory-t2','container_cpus':16,'container_memory_mib':3008,
             'duckdb_memory_mb':1536,'threads':2}]+[
            {'name':'aggregate-eight-t'+str(n),'container_cpus':16,
             'container_memory_mib':8*allocation['memory'],'duckdb_memory_mb':8*allocation['duckdb-memory-mb'],
             'threads':n} for n in (2,4,8,16)]



def account_plan(client):
    try:
        data=client('freetier').get_account_plan_state()
        return {key:str(data[key]) for key in ('accountId','accountPlanType','accountPlanStatus') if key in data}
    except Exception as error:
        return {'accountPlanType':'UNKNOWN','error_type':type(error).__name__,
                'error_code':(getattr(error,'response',None) or {}).get('Error',{}).get('Code')}


def eligible_for_account(shape,state):
    return shape.get('FreeTierEligible') is True or state.get('accountPlanType')=='PAID'


def eligibility(scale,output,session=None,vcpus=16):
    scale,output=Path(scale),Path(output)
    parent=read(scale/'plan.json')
    plan,client=extension_context(Path(parent['parent_dir']),scale,session)
    state=account_plan(client);ec2=client('ec2')
    kind,_=candidate(vcpus)
    shape=ec2.describe_instance_types(InstanceTypes=[kind])['InstanceTypes'][0]
    eligible=[]
    for page in ec2.get_paginator('describe_instance_types').paginate(Filters=[{'Name':'free-tier-eligible','Values':['true']}]):
        for item in page['InstanceTypes']:
            eligible.append({'instance_type':item['InstanceType'],'vcpus':item['VCpuInfo']['DefaultVCpus'],
                             'memory_mib':item['MemoryInfo']['SizeInMiB'],
                             'architectures':item['ProcessorInfo']['SupportedArchitectures']})
    larger=[r for r in eligible if r['vcpus']>2 and 'x86_64' in r['architectures']]
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'account':plan['account'],'region':plan['region'],
            'account_plan':state,'candidate_free_tier_eligible':shape.get('FreeTierEligible'),
            'candidate_allowed_by_plan':eligible_for_account(shape,state),
            'eligible_instance_types':sorted(eligible,key=lambda r:r['instance_type']),
            'larger_eligible_x64_candidates':larger,'scope':'Read-only account plan and eligible-instance catalog; no upgrades or launches'}
    save(output/'eligibility.json',report)
    print('Account plan:',state)
    print(kind+' Free Tier eligible:',report['candidate_free_tier_eligible'])
    for item in report['eligible_instance_types']:
        print(item['instance_type'],'vCPUs='+str(item['vcpus']),'memory MiB='+str(item['memory_mib']),item['architectures'])
    print('Larger eligible x64 candidates:',len(larger))
    print('Saved:',output/'eligibility.json')
    print('Read-only. No account upgrade, VM launch, deletion or SQL submitted.')
    return report


def preflight(scale,output,session=None,vcpus=16):
    scale,output=Path(scale),Path(output)
    frozen=read(scale/'plan.json')
    plan,client=extension_context(Path(frozen['parent_dir']),scale,session)
    stack=extension_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Owned extension stack is not ready')
    require_previous_runs(scale,client,'main')
    require_idle(Path(plan['foundation_dir']),client)
    for directory in (scale,Path(plan['parent_dir'])):
        for path in (directory/'s3-diagnostics').glob('*/status.json'):
            state=read(path)
            if state['state']!='complete' or state['valid']!=state['total']:
                raise ValueError('Request diagnostic is unresolved: '+str(path))
    package=scale/'package.zip'
    if hashlib.sha256(package.read_bytes()).hexdigest()!=plan['package_sha256']:
        raise ValueError('Frozen native package changed')
    kind,host_memory_mib=candidate(vcpus);ec2=client('ec2')
    shape=ec2.describe_instance_types(InstanceTypes=[kind])['InstanceTypes'][0]
    if (shape['VCpuInfo']['DefaultVCpus']!=vcpus or shape['MemoryInfo']['SizeInMiB']!=host_memory_mib
            or 'x86_64' not in shape['ProcessorInfo']['SupportedArchitectures']):
        raise ValueError('Candidate CPU/memory/architecture differs from selected size')
    state=account_plan(client)
    account_eligible=eligible_for_account(shape,state)
    budget=quota_snapshot(client,vcpus)
    offered=bool(ec2.describe_instance_type_offerings(LocationType='availability-zone',Filters=[
        {'Name':'location','Values':[plan['zone']]},{'Name':'instance-type','Values':[kind]}])['InstanceTypeOfferings'])
    images=ec2.describe_images(ImageIds=[plan['ami']])['Images']
    routed=public_route(ec2,plan['subnet_id'],plan['vpc_id'])
    image_ready=len(images)==1 and images[0]['State']=='available' and images[0]['Architecture']=='x86_64'
    # Read-only S3 identity checks; the new experiment must reuse exactly these objects.
    for obj in plan['input_objects']:
        head=client('s3').head_object(Bucket=plan['input']['bucket']['bucket'],Key=obj['key'])
        if head['ContentLength']!=obj['bytes'] or head['ETag']!=obj['etag'] or (obj.get('version_id') and head.get('VersionId')!=obj['version_id']):
            raise ValueError('SF10 input identity changed')
    driver=ec2.describe_instances(InstanceIds=[plan['driver_id']])['Reservations'][0]['Instances'][0]
    if driver['State']['Name']!='running' or driver['VpcId']!=plan['vpc_id']:
        raise ValueError('Existing driver is not ready')
    queries={key:value for key,value in price_queries(plan['region'],{kind}).items()
             if key in ('compute-'+kind,'gp3-storage','gp3-throughput','gp3-iops','vpc')}
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ');snapshot=output/'preflights'/stamp
    status=collect_prices(client('pricing'),queries,snapshot/'pricing')
    save(snapshot/'pricing-status.json',status)
    if not status['complete']:raise ValueError('List-price collection incomplete; inspect '+str(snapshot))
    compute=rate(read(snapshot/'pricing'/('compute-'+kind+'.json')),'BoxUsage:'+kind,'Hrs')
    disk=rate(read(snapshot/'pricing/gp3-storage.json'),'EBS:VolumeUsage.gp3','GB-Mo')
    ipv4=rate(read(snapshot/'pricing/vpc.json'),'USE1-PublicIPv4:InUseAddress','Hrs')
    hourly={'compute':compute['usd_per_unit'],'30gib_gp3':30*disk['usd_per_unit']*3600/MONTH_SECONDS,
            'public_ipv4':ipv4['usd_per_unit']}
    hourly['subtotal']=sum(hourly.values())
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'account':plan['account'],'region':plan['region'],
            'scale_dir':str(scale),'scale_stack_id':stack['StackId'],'package_sha256':plan['package_sha256'],
            'input_objects':plan['input_objects'],'instance_type':kind,'vcpus':vcpus,'host_memory_mib':host_memory_mib,
            'cpu_options':shape['VCpuInfo'],'zone':plan['zone'],'ami':plan['ami'],'quota':budget,
            'profiles':profiles(plan['allocation'],vcpus),'pricing_evidence':str(snapshot),
            'rates':{'compute':compute,'disk':disk,'ipv4':ipv4},'hourly_usd':hourly,
            'checks':{'offered':offered,'public_bootstrap_route':routed,'ami_available':image_ready,
                      'capacity_reserved':False,'resources_created':0,'benchmark_queries':0},
            'account_plan':state,'candidate_free_tier_eligible':shape.get('FreeTierEligible'),
            'account_eligible':account_eligible,
            'ready_to_plan_launch':budget['quota_headroom'] and offered and routed and image_ready and account_eligible,
            'scope':'Read-only candidate and price evidence. CPU/memory budgets are explicit; equal vCPU counts do not establish equal effective capacity.',
            'measurement_plan':'Three queries x five profiles x three repetitions = 45 complete-query measurements; no new data generation.'}
    save(snapshot/'preflight.json',report);save(output/'preflight.json',report)
    print('Candidate:',kind,str(vcpus)+' vCPUs;',str(host_memory_mib//1024)+' GiB host memory; zone:',plan['zone'])
    print('Regional estimated usage:',budget['conservative_active_vcpus'],'+ '+str(vcpus)+'; quota:',budget['regional_vcpu_quota'],'headroom:',budget['quota_headroom'])
    print('New VM allocation at saved list rates: $'+format(hourly['subtotal'],'.6f')+'/hour (compute + 30-GiB gp3 + public IPv4).')
    print('Account plan:',state,'candidate Free Tier eligible:',shape.get('FreeTierEligible'),'account eligibility:',account_eligible)
    print('Profiles:')
    for row in report['profiles']:
        print(' ',row['name'],'threads='+str(row['threads']),'container MiB='+str(row['container_memory_mib']),
              'DuckDB MiB='+str(row['duckdb_memory_mb']),'container CPU quota='+str(row['container_cpus']))
    print('Frozen SF10 objects verified:',len(plan['input_objects']))
    print('Ready to plan launch:',report['ready_to_plan_launch'])
    print('Saved:',output/'preflight.json')
    print('Read-only preflight. No VM, service, IAM/network changes or SQL submitted.')
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['preflight','launch','status','diagnose','eligibility','install','install-status','run','run-status','summarize'])
    parser.add_argument('--scale-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-scale'))
    parser.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-vertical'))
    parser.add_argument('--vcpus',type=int,choices=[16,32],default=16,help='Preflight/eligibility candidate; later steps use the frozen plan')
    parser.add_argument('--run-id',default='vertical-01')
    parser.add_argument('--repetitions',type=int,default=3)
    args=parser.parse_args()
    if args.command=='preflight':preflight(args.scale_dir,args.output_dir,vcpus=args.vcpus)
    elif args.command=='eligibility':eligibility(args.scale_dir,args.output_dir,vcpus=args.vcpus)
    elif args.command in ('install','install-status'):
        from evaluation.sql.parallel_ec2_vertical_install import install,install_status
        if args.command=='install':install(args.scale_dir,args.output_dir)
        else:install_status(args.scale_dir,args.output_dir)
    elif args.command in ('run','run-status','summarize'):
        from evaluation.sql.parallel_ec2_vertical_run import run,summarize
        if args.command=='run':run(args.scale_dir,args.output_dir,args.run_id,args.repetitions)
        elif args.command=='summarize':summarize(args.output_dir,args.run_id)
        else:
            import json
            if not __import__('re').fullmatch(r'[a-z][a-z0-9-]{0,39}',args.run_id):raise ValueError('Invalid run ID')
            print(json.dumps(read(args.output_dir/'runs'/args.run_id/'status.json'),indent=2))
    else:
        from evaluation.sql.parallel_ec2_vertical_provision import launch,status,diagnose
        if args.command=='launch':launch(args.scale_dir,args.output_dir)
        elif args.command=='status':status(args.scale_dir,args.output_dir)
        else:diagnose(args.scale_dir,args.output_dir)


if __name__=='__main__':main()

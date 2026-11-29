"""Foreground orchestration; all query timers run on the existing cloud driver."""
from datetime import datetime,timezone
import fcntl
import hashlib
import inspect
import json
from pathlib import Path
import re
import shlex
from statistics import mean,median
import time

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_vertical_provision import context,owned_stack
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_ec2_cluster_replay import REMOTE as DRIVER_LAUNCH
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from evaluation.sql.parallel_ec2_cluster_s3 import control_read

ACTIVATE=r'''
import hashlib,json,sys,time,urllib.request
from pathlib import Path
import boto3
root=Path(REQUEST['root']);config=json.loads((root/'config.json').read_text())
assert hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest()==REQUEST['health']['config_sha256'],'Config changed'
assert hashlib.sha256((root/'parallel_ec2_vertical_service.py').read_bytes()).hexdigest()==REQUEST['service_sha256'],'Activation source changed'
sys.path.insert(0,str(root))
from parallel_ec2_vertical_service import activate
marker=root/'activations'/REQUEST['run_id'];marker.parent.mkdir(exist_ok=True)
with marker.open('x') as stream:stream.write('Activation attempted; inspect before any repeat')
activate(root,'aggregate-eight-t2')
token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
report={'state':'failed','run_id':REQUEST['run_id'],'benchmark_queries_submitted':0}
for attempt in range(60):
    try:
        req=urllib.request.Request('http://'+config['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(req,timeout=3) as response:health=json.load(response)
        if all(health.get(k)==v for k,v in REQUEST['health'].items()) and health.get('status')=='ready' and health.get('benchmark_queries_submitted')==0:
            report.update(state='complete',health=health);break
    except Exception:pass
    time.sleep(2)
s3=boto3.client('s3',region_name=REQUEST['region'])
s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],Body=json.dumps(report).encode())
print(json.dumps(report),flush=True)
if report['state']!='complete':raise SystemExit(1)
'''


def batches(profiles,repetitions=3):
    if type(repetitions) is not int or not 1<=repetitions<=10 or len(profiles)!=5:
        raise ValueError('Expected the five frozen profiles and 1..10 repetitions')
    output=[]
    groups={}
    for profile in profiles:
        name='small' if profile['container_memory_mib']==3008 else 'aggregate'
        groups.setdefault(name,[]).append(profile)
    for name,selected in groups.items():
        cases=[]
        for repetition in range(repetitions):
            rotated=selected[repetition%len(selected):]+selected[:repetition%len(selected)]
            for query in ('q6','q1','q12'):
                for profile in rotated:cases.append({'repetition':repetition+1,'query':query,'profile':profile})
        output.append({'name':name,'cases':cases})
    return output


def aggregate_health(initial,profiles):
    selected=[p for p in profiles if p['container_memory_mib']==max(r['container_memory_mib'] for r in profiles)]
    starter=next(p for p in selected if p['threads']==2)
    return {**initial,'profile':starter,'threads':2,'duckdb_memory_mb':starter['duckdb_memory_mb'],
            'cpu_max':str(starter['container_cpus']*100000)+' 100000',
            'memory_max':str(starter['container_memory_mib']*1024*1024),
            'available_profiles':[p['name'] for p in selected]}


def wait_command(ssm,command_id,instance_id,timeout=1800):
    deadline=time.monotonic()+timeout
    while True:
        try:result=control_read(lambda:ssm.get_command_invocation(CommandId=command_id,InstanceId=instance_id))
        except Exception as error:
            if (getattr(error,'response',None) or {}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
            result={'Status':'Pending'}
        if result['Status'] not in ('Pending','InProgress','Delayed'):return result['Status']
        if time.monotonic()>deadline:raise TimeoutError('Control outcome unknown; do not resubmit')
        time.sleep(3)


def submit(folder,instance_id,program,ssm,timeout=1800):
    folder.mkdir(parents=True,exist_ok=False)
    save(folder/'submission.json',{'state':'submitting','instance_id':instance_id})
    response=ssm.send_command(InstanceIds=[instance_id],DocumentName='AWS-RunShellScript',
        Parameters={'commands':[shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])],
                    'executionTimeout':[str(timeout)]})
    command_id=response['Command']['CommandId']
    save(folder/'submission.json',{'state':'submitted','instance_id':instance_id,'command_id':command_id})
    return command_id


def run(scale,output,run_id,repetitions=3,session=None):
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,39}',run_id):raise ValueError('Invalid run ID')
    scale,output=Path(scale),Path(output);folder=output/'runs'/run_id
    if folder.exists():print('Run already recorded; use run-status. Do not resubmit.');return
    lock=(output/'.run-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    plan,client=context(scale,output,session);stack=owned_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Owned larger VM is not ready')
    ready=read(output/'driver-readiness.json');installation=read(output/'installation.json')
    if not ready['all_ready'] or ready['report']['installation']!=installation['installation']:raise ValueError('Private driver readiness required')
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    if outputs['InstanceId']!=installation['instance_id'] or outputs['ServerIp']!=installation['ip']:raise ValueError('Installed target identity differs')
    require_previous_runs(scale,client,'main');require_idle(Path(plan['foundation_dir']),client)
    for previous in (output/'runs').glob('*/status.json'):
        if read(previous)['state']!='complete':raise ValueError('Previous larger-VM run is unresolved')
    all_batches=batches(plan['profiles'],repetitions)
    initial=installation['request']['health'];aggregate=aggregate_health(initial,plan['profiles'])
    s3,ssm=client('s3'),client('ssm');folder.mkdir(parents=True)
    state={'state':'preparing','completed':0,'valid':0,'total':sum(len(b['cases']) for b in all_batches),
           'current':None,'automatic_retries':False,'warmup':False,'started_at':datetime.now(timezone.utc).isoformat(),
           'orchestration_begin_unix':time.time()}
    save(folder/'settings.json',{'profiles':plan['profiles'],'repetitions':repetitions,'input':plan['input'],
        'input_objects':plan['input_objects'],'package_sha256':plan['package_sha256'],'instance_id':installation['instance_id'],
        'cpu_quota':plan['vcpus'],'batches':[b['name'] for b in all_batches],'scope':'Cloud-driver private HTTP timings; memory activation and report transfers excluded from individual query timing'})
    save(folder/'status.json',state)
    validation=('import math\n\n'+inspect.getsource(rows_match)).encode()
    worker=Path(__file__).with_name('parallel_ec2_vertical_worker.py').read_bytes()
    try:
        for batch in all_batches:
            name=batch['name'];state.update(state='running',current=name);save(folder/'status.json',state)
            reports='reports/sql-parallel-vertical-runs/'+plan['owner']+'/'+run_id+'/'+name+'/'
            health=initial if name=='small' else aggregate
            if name=='aggregate' and aggregate!=initial:
                request={'root':installation['request']['root'],'run_id':run_id,'region':plan['region'],
                         'bucket':plan['artifact_bucket'],'report_key':reports+'activation.json','health':aggregate,
                         'service_sha256':installation['request']['files']['parallel_ec2_vertical_service.py']['sha256']}
                code='REQUEST='+repr(request)+'\n'+ACTIVATE
                command_id=submit(folder/'activation',installation['instance_id'],code,ssm,300)
                if wait_command(ssm,command_id,installation['instance_id'],360)!='Success':raise RuntimeError('Memory activation failed; inspect before any repeat')
                report=control_read(lambda:json.loads(s3.get_object(Bucket=plan['artifact_bucket'],Key=request['report_key'])['Body'].read()))
                save(folder/'activation/result.json',report)
                if report['state']!='complete':raise RuntimeError('Memory activation readiness failed')
            settings={'region':plan['region'],'bucket':plan['artifact_bucket'],'report_prefix':reports,
                      'secret_id':plan['secret_id'],'server_ip':installation['ip'],'health':health,'cases':batch['cases'],
                      'input':plan['input'],'input_objects':plan['input_objects'],'expected':plan['expected'],
                      'package_sha256':plan['package_sha256'],'memory_batch':name}
            files={'worker.py':worker,'validation.py':validation,'settings.json':(json.dumps(settings,indent=2)+'\n').encode()}
            prefix='artifacts/sql-parallel-vertical-runs/'+plan['owner']+'/'+run_id+'/'+name+'/'
            request={'owner':plan['owner'],'run_id':run_id+'-'+name,'region':plan['region'],'bucket':plan['artifact_bucket'],
                     'files':{n:{'key':prefix+n,'sha256':hashlib.sha256(body).hexdigest()} for n,body in files.items()}}
            for n,body in files.items():s3.put_object(Bucket=plan['artifact_bucket'],Key=prefix+n,Body=body)
            local=folder/name;local.mkdir();save(local/'settings.json',settings)
            code='REQUEST='+repr(request)+'\n'+DRIVER_LAUNCH.replace('/opt/sebs-sql-cluster-driver','/opt/sebs-sql-vertical-driver')
            command_id=submit(local/'command',plan['driver_id'],code,ssm)
            print('Batch',name,'submitted:',len(batch['cases']),'queries; timings run on the cloud driver.',flush=True)
            dispatch_status=wait_command(ssm,command_id,plan['driver_id'])
            for filename in ('status.json','runs.json','environment.json'):
                body=control_read(lambda filename=filename:s3.get_object(Bucket=plan['artifact_bucket'],Key=reports+filename)['Body'].read())
                (local/filename).write_bytes(body)
            remote=read(local/'status.json')
            if dispatch_status!='Success' or remote['state']!='complete' or remote['valid']!=len(batch['cases']):
                raise RuntimeError('Measured batch failed or uncertain; no query retried')
            state['completed']+=remote['completed'];state['valid']+=remote['valid'];save(folder/'status.json',state)
            print('Batch',name,'complete:',remote['valid'],'validated.',flush=True)
        state.update(state='complete',current=None,orchestration_end_unix=time.time(),finished_at=datetime.now(timezone.utc).isoformat())
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Stopped; inspect saved command/response evidence; no query retried')
        raise
    finally:save(folder/'status.json',state)
    summarize(output,run_id)


def summarize(output,run_id):
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,39}',run_id):raise ValueError('Invalid run ID')
    folder=Path(output)/'runs'/run_id;state=read(folder/'status.json')
    if state['state']!='complete' or state['valid']!=state['total']:raise ValueError('Run is incomplete')
    rows=[]
    master=read(folder/'settings.json')
    for name in master.get('batches',('small','aggregate')):
        runs=read(folder/name/'runs.json');settings=read(folder/name/'settings.json');environment=read(folder/name/'environment.json')
        if len(runs)!=len(settings['cases']) or any(r['failure'] or not r['valid'] for r in runs):raise ValueError('Missing or invalid observations')
        if environment['after']['benchmark_queries_submitted']-environment['before']['benchmark_queries_submitted']!=len(runs):raise ValueError('Query counters differ')
        for query in ('q6','q1','q12'):
            for profile in {r['profile']['name']:r['profile'] for r in runs}.values():
                selected=[r for r in runs if r['query']==query and r['profile']==profile]
                steady=[r for r in selected if not r['first_request']]
                row={'query':query,'profile':profile,'n':len(selected),'mean_s':mean(r['client_s'] for r in selected),
                     'median_s':median(r['client_s'] for r in selected),'app_handler_mean_s':mean(r['app_handler_s'] for r in selected),
                     'first_use_runs':len(selected)-len(steady),'steady_n':len(steady),
                     'steady_mean_s':mean(r['client_s'] for r in steady) if steady else None}
                rows.append(row)
                print(query,profile['name'],'valid='+str(len(selected))+'/'+str(len(selected)),
                      'mean='+format(row['mean_s'],'.3f')+'s','first_use='+str(row['first_use_runs']))
    save(folder/'summary.json',{'rows':rows,'scope':'Profile-off cloud-driver timings; first service use is not Lambda cold start. Dollar costs and S3 diagnostics are separate.'})
    print('Saved:',folder/'summary.json')

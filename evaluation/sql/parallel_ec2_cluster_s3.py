"""Explicit S3-only diagnostics through native stage plans on existing EC2 containers.

Foreground coordinator: no provisioning, service replacement or automatic query retry.
SSM/control/receipt traffic is outside native query request counters and timing claims.
"""
import argparse
import fcntl
from concurrent.futures import ThreadPoolExecutor
import copy
from datetime import datetime, timezone
import hashlib
import inspect
import json
from pathlib import Path
import re
import shlex
import time

from evaluation.sql.parallel_ec2 import read, save
from evaluation.sql.parallel_ec2_cluster import cluster_context, owned_stack, canonical_sha
from evaluation.sql.parallel_ec2_cluster_replay import require_previous_runs
from evaluation.sql.parallel_ec2_cluster_runtime import validate_task, STAGES
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_s3_report import request_counts
from sebs.experiments.sql_parallel import parallel_query

# Runs inside the already limited worker container, independently of its HTTP process.
TASK_PROGRAM = r'''
import copy,hashlib,json,os,sys
from pathlib import Path
root=Path(REQUEST['root']);config=json.loads((root/'config.json').read_text())
assert hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest()==REQUEST['config_sha256'],'Config changed'
for name,sha in config['package_members'].items():
    assert hashlib.sha256((root/'package'/name).read_bytes()).hexdigest()==sha,'Package changed'
sys.path[:0]=[str(root/'package'),str(root/'package/.python_packages/lib/site-packages')]
import boto3
credentials=boto3.Session(region_name=config['region']).get_credentials().get_frozen_credentials()
assert credentials.token,'Expected temporary role credentials'
os.environ.update(AWS_ACCESS_KEY_ID=credentials.access_key,AWS_SECRET_ACCESS_KEY=credentials.secret_key,
                  AWS_SESSION_TOKEN=credentials.token,AWS_REGION=config['region'],
                  AWS_LAMBDA_FUNCTION_MEMORY_SIZE=str(config['settings']['memory']))
import duckdb
assert duckdb.__version__=='2.0.0','DuckDB version differs'
from function import function as native
event=copy.deepcopy(config['input']);event.update(validate_task(REQUEST['task'],config))
event.update(threads=config['settings']['threads'],memory_limit_mb=config['settings']['duckdb-memory-mb'],
             profile=True,s3_accounting=True)
native.validate_event(event)
response=native.handler(event)
print('SEBS_DIAG_RESULT='+json.dumps({'response':response,'cpu_max':Path('/sys/fs/cgroup/cpu.max').read_text().strip(),
    'memory_max':Path('/sys/fs/cgroup/memory.max').read_text().strip(),'worker':config['worker_index']}),flush=True)
'''

# Host-only control: no native query here. The result receipt is written after accounting ends.
HOST_PROGRAM = r'''
import fcntl,json,subprocess,urllib.request
from pathlib import Path
import boto3
root=Path(REQUEST['root']);lock=(root/'.s3-diagnostic-lock').open('a')
fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
s3=boto3.client('s3',region_name=REQUEST['region'])
receipt={'state':'failed','task_id':REQUEST['task_id'],'worker':REQUEST['worker']}
try:
    config=json.loads((root/'config.json').read_text())
    token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def health():
        request=urllib.request.Request('http://'+config['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(request,timeout=10) as response:return json.load(response)
    container=json.loads(subprocess.check_output(['docker','inspect','sebs-sql-cluster'],text=True))[0]
    assert container['State']['Running'] and container['Config']['Labels'].get('sebs.sql.cluster.owner')==REQUEST['owner'],'Container ownership/state changed'
    limits=container['HostConfig'];memory=config['settings']['memory']*1024*1024
    assert limits['NanoCpus']==2000000000 and limits['Memory']==memory and limits['MemorySwap']==memory,'Container allocation changed'
    before=health()
    assert all(before.get(k)==v for k,v in REQUEST['health'].items()),'Service identity changed'
    if REQUEST['task'] is not None:
        marker=root/'s3-diagnostic-tasks'/REQUEST['task_id'];marker.parent.mkdir(exist_ok=True)
        with marker.open('x') as stream:stream.write('Attempt recorded; never automatically repeat')
        result=subprocess.run(['docker','exec','-i','sebs-sql-cluster','/var/lang/bin/python','-c',REQUEST['program']],
            capture_output=True,text=True,timeout=300)
        assert result.returncode==0,'Native diagnostic subprocess failed; raw output omitted'
        lines=[line for line in result.stdout.splitlines() if line.startswith('SEBS_DIAG_RESULT=')]
        assert len(lines)==1,'Missing or ambiguous result'
        receipt.update(json.loads(lines[0].split('=',1)[1]))
    after=health()
    assert after['benchmark_queries_submitted']==before['benchmark_queries_submitted'],'Concurrent HTTP query detected'
    receipt.update(state='complete',health_before=before,health_after=after)
except BaseException as error:
    receipt.update(error_type=type(error).__name__,error='Diagnostic stopped; no automatic query retry; raw exception omitted')
s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['receipt_key'],Body=json.dumps(receipt).encode())
print(json.dumps({'state':receipt['state'],'task_id':REQUEST['task_id']}),flush=True)
if receipt['state']!='complete':raise SystemExit(1)
'''


def program(request):
    task_request={key:request[key] for key in ('root','config_sha256','task')}
    code='REQUEST='+repr(task_request)+'\nSTAGES='+repr(STAGES)+'\n'+inspect.getsource(validate_task)+'\n'+TASK_PROGRAM
    host={**request,'program':code}
    return 'REQUEST='+repr(host)+'\n'+HOST_PROGRAM


def execute_cases(settings, dispatch, checkpoint):
    """All producer tasks drain before failures stop the plan; no implicit retries."""
    runs=[];tasks=[]
    for query in settings['queries']:
        for workers in settings['workers']:
            run_id=query+'-w'+str(workers)
            checkpoint(runs,tasks,run_id)
            def stage(name, payloads, limit):
                if not payloads or len(payloads)>limit or limit>len(settings['nodes']):
                    raise ValueError('Unexpected stage allocation')
                jobs=[(settings['nodes'][i],run_id+'-'+name+'-'+str(i),payload)
                      for i,payload in enumerate(payloads)]
                with ThreadPoolExecutor(max_workers=limit) as pool:
                    futures=[pool.submit(dispatch,*job) for job in jobs]
                    results=[];errors=[]
                    for job,future in zip(jobs,futures):
                        try:
                            receipt=future.result()
                            if receipt['state']!='complete':raise RuntimeError('Task receipt failed')
                            response=receipt['response'];counts=request_counts(response['measurement'],include_completed=True)
                            result=response['result']
                            objects=int('key' in result)+sum(len(v) for v in result.get('partitions',{}).values())
                            if counts['completed_uploads']!=objects:raise ValueError('Upload/object mismatch')
                            tasks.append({'run_id':run_id,'task_id':job[1],'worker':job[0]['worker'],
                                          'response':response,'counts':counts,'receipt':receipt})
                            results.append(response)
                        except BaseException as error:errors.append(error)
                checkpoint(runs,tasks,run_id)
                if errors:raise RuntimeError('Stage failed or unknown; inspect receipts; no query retried') from errors[0]
                return results
            rows=parallel_query(query,settings['input']['tables'],workers,
                                settings['stage_prefix']+'/s3-diagnostic/'+settings['run_id']+'/'+run_id,stage)
            if not rows_match(rows,settings['expected'][query]):raise ValueError('Final answer mismatch')
            selected=[t for t in tasks if t['run_id']==run_id]
            counts={key:sum(t['counts'][key] for t in selected) for key in ('get','head','put','completed_uploads')}
            runs.append({'run_id':run_id,'query':query,'mode':'parallel','workers':workers,'valid':True,'counts':counts})
            checkpoint(runs,tasks,None)
            print(query,'workers='+str(workers),'valid=True',counts,flush=True)
    return runs,tasks


def control_read(operation):
    """Bounded retries for receipt/status reads only; never for SendCommand."""
    from botocore.exceptions import (ConnectionClosedError, EndpointConnectionError,
        ConnectTimeoutError, ReadTimeoutError, ResponseStreamingError, IncompleteReadError)
    transient=(ConnectionClosedError,EndpointConnectionError,ConnectTimeoutError,ReadTimeoutError,
               ResponseStreamingError,IncompleteReadError)
    for attempt in range(4):
        try:return operation()
        except Exception as error:
            code=(getattr(error,'response',None) or {}).get('Error',{}).get('Code')
            if (not isinstance(error,transient) and code not in
                    ('SlowDown','Throttling','ThrottlingException','RequestTimeout','InternalError',
                     'ServiceUnavailable','500','502','503','504')) or attempt==3:
                raise
            time.sleep(.25*2**attempt)


def dispatch_task(folder,task_id,node,request,ssm,s3):
    """Recover a recorded command's receipt; only never-recorded tasks may submit."""
    path=Path(folder)/'commands'/task_id
    if path.exists():
        if not (path/'request.json').exists() or read(path/'request.json')!=request:
            raise ValueError('Recorded task request differs; do not resubmit')
        submission=read(path/'submission.json') if (path/'submission.json').exists() else {}
        if (submission.get('state')!='submitted' or not submission.get('command_id')
                or submission.get('instance_id')!=node['instance_id']):
            raise RuntimeError('Ambiguous original submission; no task may be repeated')
        command_id=submission['command_id']
    else:
        path.mkdir(parents=True,exist_ok=False)
        save(path/'request.json',request)
        command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program(request)])
        save(path/'submission.json',{'state':'submitting'})
        response=ssm.send_command(InstanceIds=[node['instance_id']],DocumentName='AWS-RunShellScript',
                                 Parameters={'commands':[command],'executionTimeout':['420']})
        command_id=response['Command']['CommandId']
        save(path/'submission.json',{'state':'submitted','command_id':command_id,'instance_id':node['instance_id']})
    cached=read(path/'control-status.json') if (path/'control-status.json').exists() else {}
    info=cached
    deadline=time.monotonic()+480
    while info.get('Status') not in ('Success','Failed','Cancelled','TimedOut','Cancelling'):
        try:
            info=control_read(lambda:ssm.get_command_invocation(CommandId=command_id,InstanceId=node['instance_id']))
        except Exception as error:
            if (getattr(error,'response',None) or {}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
            info={'Status':'Pending'}
        if info['Status'] not in ('Pending','InProgress','Delayed'):break
        if time.monotonic()>deadline:raise TimeoutError('SSM result unknown; do not repeat query')
        time.sleep(2)
    save(path/'control-status.json',{'Status':info['Status']})
    if (path/'receipt.json').exists():receipt=read(path/'receipt.json')
    else:
        receipt=control_read(lambda:json.loads(s3.get_object(Bucket=request['bucket'],Key=request['receipt_key'])['Body'].read()))
        save(path/'receipt.json',receipt)
    if (info['Status']!='Success' or receipt.get('state')!='complete'
            or receipt.get('task_id')!=request['task_id'] or receipt.get('worker')!=node['worker']):
        raise RuntimeError('Task failed or receipt identity differs; no query retried')
    return receipt


def run(directory, run_id, session=None, *, context_provider=None, stack_provider=None, previous_checker=None, workers=None, resume=False):
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,39}',run_id):raise ValueError('Invalid run ID')
    directory=Path(directory);folder=directory/'s3-diagnostics'/run_id
    if folder.exists() and not resume:
        print('Diagnostic already recorded; use status. Do not resubmit.');return
    if resume and (not folder.exists() or read(folder/'status.json')['state']!='failed'):
        raise ValueError('Recovery requires an existing failed diagnostic')
    coordinator_lock=(directory/'.s3-diagnostic-coordinator.lock').open('a')
    fcntl.flock(coordinator_lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    directory,plan,client=(context_provider or cluster_context)(directory,session)
    selected_workers=list(plan['worker_counts'] if workers is None else workers)
    if (not selected_workers or len(set(selected_workers))!=len(selected_workers)
            or any(type(w) is not int or w not in plan['worker_counts'] or w>plan['max_workers'] for w in selected_workers)):
        raise ValueError('Unsupported physical-worker diagnostic selection')
    stack=(stack_provider or owned_stack)(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Owned cluster is not ready')
    require_idle(Path(plan['foundation_dir']),client)
    (previous_checker or require_previous_runs)(directory,client,'main')
    for previous in (directory/'s3-diagnostics').glob('*/status.json'):
        if previous.parent!=folder and read(previous)['state']!='complete':raise ValueError('Previous diagnostic is unresolved')
    installation=read(directory/'installation.json')
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
    nodes=sorted(installation['workers'],key=lambda n:n['worker'])
    if len(nodes)!=plan['max_workers']:raise ValueError('Worker count changed')
    for n in nodes:
        i=n['worker']
        if n['instance_id']!=outputs['Worker'+str(i)+'Id'] or n['ip']!=outputs['Worker'+str(i)+'Ip']:
            raise ValueError('Worker identity changed')
    s3=client('s3');ssm=client('ssm')
    for item in plan['input_objects']:
        head=s3.head_object(Bucket=plan['input']['bucket']['bucket'],Key=item['key'])
        if head['ContentLength']!=item['bytes'] or head['ETag']!=item['etag'] or (item.get('version_id') and head.get('VersionId')!=item['version_id']):
            raise ValueError('Frozen input changed')
    folder.mkdir(parents=True,exist_ok=resume)
    settings={'run_id':run_id,'region':plan['region'],'bucket':plan['artifact_bucket'],'owner':plan['owner'],
              'nodes':nodes,'queries':['q6','q1','q12'],'workers':selected_workers,
              'input':plan['input'],'input_objects':plan['input_objects'],'stage_prefix':plan['stage_prefix'],
              'expected':plan['expected'],'package_sha256':plan['package_sha256'],'allocation':plan['allocation'],
              'profile':True,'s3_accounting':True,'automatic_retries':False,
              'scope':'Request-count diagnostic only; SSM/process/control overhead is not performance evidence',
              'program_sha256':hashlib.sha256((Path(__file__).read_bytes())).hexdigest()}
    if resume:
        previous_settings=read(folder/'settings.json')
        if {k:v for k,v in previous_settings.items() if k!='program_sha256'}!={k:v for k,v in settings.items() if k!='program_sha256'}:
            raise ValueError('Diagnostic inputs, package, allocation or worker identities changed')
        settings=previous_settings
        recovery=folder/'recovery'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        recovery.mkdir(parents=True,exist_ok=False)
        for name in ['status.json','runs.json','tasks.json','settings.json']:
            if (folder/name).exists():(recovery/name).write_bytes((folder/name).read_bytes())
        save(recovery/'recovery.json',{'scope':'Recover command receipts, then submit only never-recorded tasks',
             'program_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()})
    else:save(folder/'settings.json',settings)
    state={'state':'checking','completed':0,'valid':0,'total':len(settings['workers'])*3,
           'automatic_retries':False,'started_at':datetime.now(timezone.utc).isoformat()}
    if resume:
        state['started_at']=read(recovery/'status.json')['started_at']
        state['recovery_started_at']=datetime.now(timezone.utc).isoformat()
    save(folder/'status.json',state)
    def dispatch(node,task_id,task):
        request={'root':'/opt/sebs-sql-cluster/'+plan['owner'],'region':plan['region'],'bucket':plan['artifact_bucket'],
                 'owner':plan['owner'],'worker':node['worker'],'health':node['health'],'config_sha256':node['health']['config_sha256'],
                 'task_id':run_id+'-'+task_id,'task':task,
                 'receipt_key':'reports/sql-parallel-cluster-s3/'+plan['owner']+'/'+run_id+'/'+task_id+'.json'}
        return dispatch_task(folder,task_id,node,request,ssm,s3)
    def checkpoint(runs,tasks,current):
        state.update(state='running',completed=len(runs),valid=len(runs),current=current)
        save(folder/'runs.json',runs);save(folder/'tasks.json',tasks);save(folder/'status.json',state)
    try:
        # Verify every existing container before any SQL is submitted.
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            probes=list(pool.map(lambda n:dispatch(n,'probe-before-'+str(n['worker']),None),nodes))
        save(folder/'environment-before.json',probes)
        if resume:
            nonce=recovery.name
            with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
                current=list(pool.map(lambda n:dispatch(n,'probe-recovery-'+nonce+'-'+str(n['worker']),None),nodes))
            save(recovery/'environment.json',current)
            if [r['health_before']['benchmark_queries_submitted'] for r in probes]!=[r['health_after']['benchmark_queries_submitted'] for r in current]:
                raise ValueError('Service query counts changed during pause; do not continue')
        runs,tasks=execute_cases(settings,dispatch,checkpoint)
        with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
            after=list(pool.map(lambda n:dispatch(n,'probe-after-'+str(n['worker']),None),nodes))
        if [r['health_before']['benchmark_queries_submitted'] for r in probes]!=[r['health_after']['benchmark_queries_submitted'] for r in after]:
            raise ValueError('Concurrent service activity detected; discard this diagnostic')
        save(folder/'environment-after.json',after)
        state.update(state='complete',current=None,finished_at=datetime.now(timezone.utc).isoformat())
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Stopped; inspect saved receipts; do not resubmit queries')
        raise
    finally:save(folder/'status.json',state)
    print('Saved:',folder,'; all diagnostic answers validated.')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('command',choices=['run','status'])
    p.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-cluster'))
    p.add_argument('--run-id',default='s3-counts-01')
    a=p.parse_args()
    if a.command=='run':run(a.state_dir,a.run_id)
    else:print(json.dumps(read(a.state_dir/'s3-diagnostics'/a.run_id/'status.json'),indent=2))


if __name__=='__main__':main()

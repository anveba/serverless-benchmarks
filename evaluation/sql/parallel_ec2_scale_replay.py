"""Native stage-plan measurements on the 32-physical-worker extension."""
import argparse
import inspect
import json
from pathlib import Path
import re
import shlex
from statistics import mean, median

from evaluation.sql.parallel_ec2 import read, save
from evaluation.sql.parallel_ec2_scale_install import cluster_context, owned_stack
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_cluster_replay import require_previous_runs as require_parent_runs
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from sebs.experiments.sql_parallel import split_files, parallel_query, schedule

RUN_ID=re.compile(r'[a-z][a-z0-9-]{0,39}')
FILES=['status.json','runs.json','tasks.json','environment.json','task-journal.jsonl']

REMOTE=r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
import boto3
root=Path('/opt/sebs-sql-cluster-driver')/REQUEST['owner'];root.mkdir(parents=True,exist_ok=True)
lock=(root/'.run-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
active=root/'active.json'
if active.exists():
    old=json.loads(active.read_text());state=root/old['run_id']/'status.json'
    assert state.exists() and json.loads(state.read_text())['state']=='complete','Previous cluster run is unresolved'
job=root/REQUEST['run_id']
assert not job.exists(),'Job already exists; no replay'
job.mkdir()
s3=boto3.client('s3',region_name=REQUEST['region'])
for name,item in REQUEST['files'].items():
    s3.download_file(REQUEST['bucket'],item['key'],str(job/name))
    assert hashlib.sha256((job/name).read_bytes()).hexdigest()==item['sha256'],'Run artifact differs'
active.write_text(json.dumps({'run_id':REQUEST['run_id']}))
with (job/'driver.log').open('w') as stream:
    result=subprocess.run(['/opt/sebs-overhead/control/bin/python',str(job/'worker.py'),str(job)],stdout=stream,stderr=subprocess.STDOUT)
print('Cluster query worker exit code:',result.returncode,flush=True)
if result.returncode:raise SystemExit(result.returncode)
'''


def plan_source():
    return '\n\n'.join(inspect.getsource(f) for f in [split_files,parallel_query,schedule])


def cases(kind, queries, workers, repetitions, maximum):
    if kind not in ('smoke','main'):raise ValueError('Unknown study kind')
    if kind=='smoke':queries,workers,repetitions=['q6','q1','q12'],[2],1
    if (not queries or len(set(queries))!=len(queries) or any(q not in ('q6','q1','q12') for q in queries)
            or not workers or len(set(workers))!=len(workers)
            or any(type(w) is not int or w not in (1,2,4,8,16,32) or w>maximum for w in workers)
            or type(repetitions) is not int or not 1<=repetitions<=10):
        raise ValueError('Use supported queries, 1/2/4/8/16/32 physical workers and 1..10 repetitions')
    return schedule({'queries':queries,'workers':workers,'repetitions':repetitions})


def context(directory,run_id,session=None):
    if not isinstance(run_id,str) or not RUN_ID.fullmatch(run_id):raise ValueError('Use a lowercase letters/digits/hyphens run ID, maximum 40 characters')
    directory,plan,client=cluster_context(directory,session)
    return directory,plan,client,directory/'runs'/run_id


def require_previous_runs(directory,client,kind):
    plan=read(Path(directory)/'plan.json')
    require_parent_runs(Path(plan['parent_dir']),client,'main')
    smoke_passed=True  # Parent smoke passed; all 32 extension applications were independently verified.
    for path in (directory/'runs').glob('*/settings.json'):
        settings=read(path)
        result=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+'status.json')
        state=json.loads(result['Body'].read())
        if state['state']!='complete' or state.get('valid')!=state.get('total'):
            raise ValueError('Prior cluster run unresolved; inspect before another run: '+str(path.parent))
        smoke_passed=smoke_passed or settings['kind']=='smoke'
    if kind!='smoke' and not smoke_passed:raise ValueError('Complete the six-query smoke run first')


def start(directory,run_id,kind='main',queries=None,workers=None,repetitions=3,session=None):
    directory,plan,client,job=context(directory,run_id,session)
    if job.exists():
        print('Run already recorded. Use run-status/collect; do not resubmit.');return
    selected=cases(kind,queries or ['q6','q1','q12'],workers or [8,16,32],repetitions,plan['max_workers'])
    ready=read(directory/'driver-readiness.json')
    installation=read(directory/'installation.json')
    if not ready['all_ready'] or ready['report']['installation']!=installation['installation']:
        raise ValueError('Require installed worker applications and driver access ready')
    stack=owned_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Cluster stack is not ready')
    outputs={item['OutputKey']:item['OutputValue'] for item in stack['Outputs']}
    nodes=[]
    for item in installation['workers']:
        index=item['worker']
        if (item['instance_id']!=outputs['Worker'+str(index)+'Id'] or item['ip']!=outputs['Worker'+str(index)+'Ip']):
            raise ValueError('Installed endpoint differs from owned stack')
        nodes.append({key:item[key] for key in ['worker','instance_id','ip','health']})
    nodes.sort(key=lambda node:node['worker'])
    if len(nodes)!=plan['max_workers'] or [n['worker'] for n in nodes]!=list(range(1,plan['max_workers']+1)):
        raise ValueError('Unexpected worker pool')
    require_idle(Path(plan['foundation_dir']),client)
    require_previous_runs(directory,client,kind)
    prefix='artifacts/sql-parallel-cluster-runs/'+plan['owner']+'/'+run_id+'/'
    reports='reports/sql-parallel-cluster-runs/'+plan['owner']+'/'+run_id+'/'
    settings={'run_id':run_id,'kind':kind,'region':plan['region'],'bucket':plan['artifact_bucket'],
              'report_prefix':reports,'nodes':nodes,'cases':selected,'input':plan['input'],
              'input_objects':plan['input_objects'],'stage_prefix':plan['stage_prefix'],'secret_id':plan['secret_id'],
              'expected':plan['expected'],'reference_sources':plan['reference_sources'],
              'package_sha256':plan['package_sha256'],'installation':installation['installation'],
              'allocation':plan['allocation'],'physical_worker_pool':plan['max_workers'],'tasks_per_vm':1,
              'profile':False,'s3_accounting':False,'automatic_retries':False,'warmup':False,
              'validation_in_timing':False,'scope':'Native SeBS SQL stage functions over 32 private EC2 HTTP workers',
              'extension_owner':plan['extension_owner'],'parent_dir':plan['parent_dir'],
              'cost_scope':'All provisioned VMs remain allocated, including inactive workers; active-worker curves are not actual fleet invoices',
              'timing':'Stage/client includes HTTP/JSON/journal work; full report and S3 control uploads between queries excluded'}
    worker=Path(__file__).with_name('parallel_ec2_cluster_worker.py').read_bytes()
    plans=plan_source().encode()
    validation=('import math\n\n'+inspect.getsource(rows_match)).encode()
    import hashlib
    settings['plan_source_sha256']=hashlib.sha256(plans).hexdigest()
    files={'worker.py':worker,'plans.py':plans,'validation.py':validation,
           'settings.json':(json.dumps(settings,indent=2)+'\n').encode()}
    request={'owner':plan['owner'],'run_id':run_id,'region':plan['region'],'bucket':plan['artifact_bucket'],
             'files':{name:{'key':prefix+name,'sha256':hashlib.sha256(body).hexdigest()} for name,body in files.items()}}
    job.mkdir(parents=True)
    save(job/'settings.json',settings)
    receipt={'state':'staging','request':request}
    save(job/'submission.json',receipt)
    for name,body in files.items():client('s3').put_object(Bucket=request['bucket'],Key=prefix+name,Body=body)
    program='import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+REMOTE
    command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
    receipt['state']='submitting';save(job/'submission.json',receipt)
    result=client('ssm').send_command(InstanceIds=[plan['driver_id']],DocumentName='AWS-RunShellScript',
        Parameters={'commands':[command],'executionTimeout':['3600']})
    receipt.update(state='submitted',command_id=result['Command']['CommandId']);save(job/'submission.json',receipt)
    print('Command ID:',receipt['command_id'])
    print('EC2',kind,'submitted:',len(selected),'complete-query cases; one task per physical VM.')
    print('Expected duration:', '1–3 minutes.' if kind=='smoke' else '5–10 minutes for 36 single/8/16/32-worker cases.')
    print('No warmup or query retries. Do not resubmit; use run-status, then collect/summarize.')


def run_status(directory,run_id,session=None):
    directory,plan,client,job=context(directory,run_id,session)
    submitted=read(job/'submission.json');settings=read(job/'settings.json')
    try:
        result=client('ssm').get_command_invocation(CommandId=submitted['command_id'],InstanceId=plan['driver_id'])
        print('Driver command:',result['Status'])
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
        print('Driver command: Pending')
    try:
        body=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+'status.json')['Body'].read()
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Run status not yet published; inspect a failed driver command before resubmitting.');return
    status=json.loads(body);save(job/'remote-status.json',status)
    print(json.dumps(status,indent=2))


def collect(directory,run_id,session=None):
    directory,plan,client,job=context(directory,run_id,session)
    settings=read(job/'settings.json');target=job/'collected';target.mkdir(exist_ok=True)
    for name in FILES:
        try:
            body=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name)['Body'].read()
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
            print('Not yet published:',name);continue
        (target/name).write_bytes(body)
    print('Collected:',target,'; no queries submitted.')


def summarize(directory,run_id):
    if not RUN_ID.fullmatch(run_id):raise ValueError('Invalid run ID')
    root=Path(directory)/'runs'/run_id
    settings=read(root/'settings.json');folder=root/'collected'
    state,runs,tasks=[read(folder/name) for name in ['status.json','runs.json','tasks.json']]
    if (state['state']!='complete' or state['valid']!=state['total'] or state['total']!=len(runs)
            or any(r.get('valid') is not True for r in runs) or any(t['failure'] for t in tasks)):
        raise ValueError('Run incomplete or invalid; retain all attempts, do not silently omit them')
    ids=[r['run_id'] for r in runs]
    keys=[(t['run_id'],t['stage'],t['task']) for t in tasks]
    if (len(set(ids))!=len(ids) or not tasks or len(set(keys))!=len(keys)
            or any(t['run_id'] not in ids or type(t.get('first_request')) is not bool for t in tasks)
            or any(type(r.get('client_s')) not in (int,float) or not r['client_s']>0 for r in runs)):
        raise ValueError('Missing, duplicate or malformed task/timing evidence')
    groups={}
    for row in runs:groups.setdefault((row['query'],row['mode'],row['workers']),[]).append(row)
    rows=[]
    for (query,mode,workers),selected in groups.items():
        ids={r['run_id'] for r in selected}
        attempts=[t for t in tasks if t['run_id'] in ids]
        startup={t['run_id'] for t in attempts if t.get('first_request') is True}
        steady=[r for r in selected if r['run_id'] not in startup]
        result={'query':query,'mode':mode,'workers':workers,'n':len(selected),'mean_s':mean(r['client_s'] for r in selected),
                'median_s':median(r['client_s'] for r in selected),'tasks_per_query':len(attempts)/len(selected),
                'first_use_runs':len(startup),'steady_n':len(steady),
                'steady_mean_s':mean(r['client_s'] for r in steady) if steady else None}
        rows.append(result)
        print(query,mode,'workers='+str(workers),'valid='+str(len(selected))+'/'+str(len(selected)),
              'mean='+format(result['mean_s'],'.3f')+'s','first_use='+str(len(startup)),
              'steady_mean='+('n/a' if result['steady_mean_s'] is None else format(result['steady_mean_s'],'.3f')+'s'))
    save(root/'summary.json',{'rows':rows,'physical_worker_pool':settings['physical_worker_pool'],
                             'cost_scope':settings['cost_scope'],'task_model':'One task per physical worker VM',
                             'startup_note':'First service use is not a Lambda cold start or proof of data-cache equality'})
    print('Saved:',root/'summary.json','; dollar costs are separate; provisioned worker VMs:',settings['physical_worker_pool'])

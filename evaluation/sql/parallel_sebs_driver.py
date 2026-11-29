"""Stage native SeBS on the existing cloud driver; prepare submits no SQL."""
import argparse
import copy
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import io
import re
import json
from pathlib import Path
import shlex
import shutil
import tarfile

from evaluation.sql.parallel_ec2 import live_context, read, save
from evaluation.sql.parallel_ec2_replay import expected_answers


DEPS=['docker','testtools','tzlocal','requests','pandas','numpy','scipy','rich','click','minio','duckdb']


def bundle(root, destination):
    root=Path(root)
    files=[root/'pyproject.toml',root/'README.md',root/'configs/systems.json']
    files += [p for p in (root/'sebs').rglob('*') if p.is_file() and (p.suffix in ('.py','.json') or p.name=='py.typed')]
    files += [p for p in (root/'benchmarks/700.analytics/710.sql-query').rglob('*')
              if p.is_file() and p.suffix in ('.py','.json','.txt','.sh','.md') and '__pycache__' not in p.parts]
    for parent in ['benchmarks','configs','dockerfiles','tools']:
        path=root/parent/'__init__.py'
        if path.exists():files.append(path)
    with tarfile.open(destination,'w:gz') as archive:
        for name in ['benchmarks','configs','dockerfiles','tools']:
            info=tarfile.TarInfo(name);info.type=tarfile.DIRTYPE;info.mode=0o755;archive.addfile(info)
        for path in sorted(set(files)):
            archive.add(path,arcname=str(path.relative_to(root)),recursive=False)
    return hashlib.sha256(Path(destination).read_bytes()).hexdigest()


PREPARE=r'''
import fcntl,hashlib,json,subprocess,tarfile
from pathlib import Path
import boto3
root=Path('/opt/sebs-parallel/native');root.mkdir(exist_ok=True)
jobs=root/'jobs';jobs.mkdir(exist_ok=True)
prepare_lock=(jobs/'.submit-lock').open('a')
fcntl.flock(prepare_lock,fcntl.LOCK_EX)
active=jobs/'active.json'
if active.exists():
    active_job=jobs/json.loads(active.read_text())['run_id']
    active_status=active_job/'driver-status.json'
    if not active_status.exists() or json.loads(active_status.read_text()).get('state')!='complete':
        raise RuntimeError('Previous native run is not complete; source refresh refused')
s3=boto3.client('s3',region_name=REQUEST['region'])
report={'status':'preparing','benchmark_queries_submitted':0}
if REQUEST.get('reuse_venv'):
    old=Path('/var/log/sebs-native-prepare.log')
    if old.exists():report['previous_prepare_tail']='\n'.join(old.read_text(errors='replace').splitlines()[-70:])
try:
    previous_requirements=(root/'requirements.txt').read_bytes() if (root/'requirements.txt').exists() else None
    for name,item in REQUEST['files'].items():
        path=root/name
        s3.download_file(REQUEST['bucket'],item['key'],str(path))
        assert hashlib.sha256(path.read_bytes()).hexdigest()==item['sha256'],'Staged artifact differs'
    repo=root/'repo';repo.mkdir(exist_ok=True)
    with tarfile.open(root/'source.tar.gz','r:gz') as archive:
        assert all(not Path(m.name).is_absolute() and '..' not in Path(m.name).parts for m in archive.getmembers())
        archive.extractall(repo,filter='data')
    venv=root/'venv'
    if not REQUEST.get('reuse_venv'):
        subprocess.run(['/usr/bin/python3','-m','venv',str(venv)],check=True)
    else:
        assert (venv/'bin/sebs').exists(),'No existing SeBS environment to refresh'
        assert previous_requirements==(root/'requirements.txt').read_bytes(),'Coordinator dependencies changed; inspect instead of silently reinstalling'
    pip=str(venv/'bin/pip')
    if not REQUEST.get('reuse_venv'):
        subprocess.run([pip,'install','--prefer-binary','setuptools>=77','wheel','-r',str(root/'requirements.txt')],check=True)
    subprocess.run([pip,'install','--no-deps','--no-build-isolation','-e',str(repo)],check=True)
    command=[str(venv/'bin/sebs'),'experiment','invoke','sql-parallel',
        '--config',str(root/'config.json'),'--attachment',str(root/'attachment.json'),
        '--attachment-check-only','--output-dir',str(root/'check')]
    result=subprocess.run(command,text=True,capture_output=True)
    if result.returncode:
        report['attachment_check_stdout']=result.stdout[-6000:]
        report['attachment_check_stderr']=result.stderr[-10000:]
        print(result.stdout,flush=True);print(result.stderr,flush=True)
        raise RuntimeError('Native SeBS attachment check failed; inspect prepare.log')
    checks=[json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
    assert checks and checks[-1]['status']=='ATTACHMENT_READY','Native SeBS check did not report readiness'
    assert checks[-1]['benchmark_queries_submitted']==0
    freeze=subprocess.check_output([pip,'freeze'],text=True)
    report.update(status='ready',native_check=checks[-1],source_sha256=REQUEST['files']['source.tar.gz']['sha256'],
                  installed_requirements=freeze.splitlines(),
                  note='Native SeBS CLI/SqlParallel/LibraryTrigger; existing function attached, no SQL or deployment updates')
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error=str(error)[:1500])
finally:
    (root/'prepare-result.json').write_text(json.dumps(report,indent=2))
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],Body=json.dumps(report,indent=2).encode())
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''


def prepare(directory, workers=None, session=None, refresh=False):
    workers=[1,2,4,8,16] if workers is None else workers
    if not workers or any(type(w) is not int or not 1<=w<=64 for w in workers) or len(set(workers))!=len(workers):
        raise ValueError('Use unique worker counts in 1..64')
    directory,plan,client=live_context(directory,session)
    local=directory/'native-sebs'
    receipt_path=local/'prepare.json'
    if receipt_path.exists() and not refresh:
        print('Preparation already recorded; use status. No resubmission.')
        return
    if refresh:
        if not receipt_path.exists():raise ValueError('No existing preparation to refresh')
        previous=read(receipt_path)
        req=previous['request']
        old_report=json.loads(client('s3').get_object(Bucket=req['bucket'],Key=req['report_key'])['Body'].read())
        if old_report.get('status') not in ('failed','ready') or old_report.get('benchmark_queries_submitted')!=0:
            raise ValueError('Refresh requires a terminal zero-query preparation; active runs are guarded remotely')
        stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        history=local/'history'/stamp;history.mkdir(parents=True)
        for name in ['prepare.json','ready.json','source.tar.gz','attachment.json','config.json','requirements.txt']:
            path=local/name
            if path.exists():shutil.copy2(path,history/name)
        save(history/'remote-result.json',old_report)
    status=read(directory/'installation-status.json')
    if not status.get('all_ready'):raise ValueError('Require both existing native package applications ready')
    lam=client('lambda')
    live=lam.get_function_configuration(FunctionName=plan['function'])
    if live['CodeSha256']!=plan['lambda_code_sha256'] or live['MemorySize']!=plan['settings']['memory']:
        raise ValueError('Native Lambda package/allocation changed')
    limits=lam.get_account_settings()['AccountLimit']
    reserved=lam.get_function_concurrency(FunctionName=plan['function']).get('ReservedConcurrentExecutions')
    budget=reserved if reserved is not None else limits['UnreservedConcurrentExecutions']
    if max(workers)>budget:raise ValueError('Requested workers exceed current available quota: '+str(budget))
    expected,reference_sources=expected_answers(plan)
    root=Path(__file__).resolve().parents[2]
    cached=read(root/'cache-sql-parallel-aws/710.sql-query/config.json')['aws']['python']['functions'][plan['function']]
    snapshot=read(Path(plan['sources'][-1]['directory'])/'invocations-processed.json')['config']['deployment']
    snapshot=copy.deepcopy(snapshot)
    snapshot['credentials']={'account_id':plan['account']}
    attachment={'schema_version':1,'account':plan['account'],'region':plan['region'],
        'function':cached,'deployment':snapshot,'code_sha256':plan['lambda_code_sha256'],
        'input':plan['input'],'input_objects':plan['input_objects'],'expected':expected,
        'reference_sources':reference_sources,'concurrency_budget':budget,
        'input_identity':hashlib.sha256(json.dumps(plan['input'],sort_keys=True).encode()).hexdigest()}
    config=read(root/'configs/sql-parallel-aws.example.json')
    config['experiments'].update(update_code=False,update_storage=False)
    config['experiments']['sql-parallel'].update({'queries':['q6','q1','q12'],'input-size':'large','workers':workers,'repetitions':3})
    config['experiments']['benchmark-inputs']['710.sql-query']['queries']=['q6','q1','q12']
    local.mkdir(parents=True,exist_ok=True)
    source_sha=bundle(root,local/'source.tar.gz')
    baseline_env=read(directory/'runs/single-baseline-01/collected/environment.json')
    requirements=[f'{name}=={version(name)}' for name in DEPS]
    requirements.append('boto3=='+baseline_env['driver_boto3'])
    (local/'requirements.txt').write_text('\n'.join(requirements)+'\n')
    save(local/'attachment.json',attachment)
    save(local/'config.json',config)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    installation=read(directory/'install.json')
    bucket=installation['bucket'];prefix='artifacts/sql-parallel-sebs/'+stamp+'/'
    request={'region':plan['region'],'bucket':bucket,'files':{},'reuse_venv':refresh,
             'report_key':'reports/sql-parallel-sebs/'+stamp+'/prepare.json'}
    for name in ['source.tar.gz','attachment.json','config.json','requirements.txt']:
        path=local/name
        request['files'][name]={'key':prefix+name,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
    save(receipt_path,{'state':'preparing','request':request,'workers':workers})
    s3=client('s3')
    for name,item in request['files'].items():s3.upload_file(str(local/name),bucket,item['key'])
    program='import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+PREPARE
    command=shlex.join(['systemd-run','--unit=sebs-native-prepare-'+stamp.lower(),'--collect',
        '--property=StandardOutput=append:/var/log/sebs-native-prepare.log',
        '--property=StandardError=append:/var/log/sebs-native-prepare.log',
        '/opt/sebs-overhead/control/bin/python','-c',program])
    save(receipt_path,{'state':'submitting','request':request,'workers':workers})
    response=client('ssm').send_command(InstanceIds=[plan['resources']['Driver']],
        DocumentName='AWS-RunShellScript',Parameters={'commands':[command],'executionTimeout':['120']})
    save(receipt_path,{'state':'submitted','request':request,'workers':workers,
                       'command_id':response['Command']['CommandId']})
    print('Native SeBS preparation submitted:',response['Command']['CommandId'])
    print('Workers:',workers,'quota budget:',budget)
    print('No SQL or Lambda deployment updates. Use status. Estimated time:',
          '1–3 minutes; existing dependencies reused.' if refresh else '3–8 minutes.')


def status(directory, session=None):
    directory,plan,client=live_context(directory,session)
    local=directory/'native-sebs';receipt=read(local/'prepare.json')
    result=client('ssm').get_command_invocation(CommandId=receipt['command_id'],InstanceId=plan['resources']['Driver'])
    print('Preparation dispatch:',result['Status'])
    if result['Status'] in ('Failed','Cancelled','TimedOut'):
        print(result.get('StandardOutputContent','')[-2000:],result.get('StandardErrorContent','')[-2000:])
    request=receipt['request']
    try:
        response=client('s3').get_object(Bucket=request['bucket'],Key=request['report_key'])
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Native SeBS preparation still pending; do not resubmit.')
        return
    report=json.loads(response['Body'].read())
    save(local/'ready.json',report)
    print('Native SeBS coordinator:',report['status'])
    if report['status']=='ready':print(json.dumps(report['native_check'],indent=2))
    else:
        print(report.get('error_type'),report.get('error'))
        if report.get('attachment_check_stderr'):print(report['attachment_check_stderr'][-6000:])
    return report



RUN_ID=re.compile(r'[a-z][a-z0-9-]{0,39}')

NATIVE_LAUNCH=r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
import boto3
root=Path('/opt/sebs-parallel/native')
jobs=root/'jobs';jobs.mkdir(exist_ok=True)
with (jobs/'.submit-lock').open('a') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    previous_baseline=Path('/opt/sebs-parallel/jobs/active.json')
    if previous_baseline.exists():
        old=json.loads(previous_baseline.read_text())
        state=Path('/opt/sebs-parallel/jobs')/old['run_id']/'status.json'
        assert state.exists() and json.loads(state.read_text())['state']=='complete','Prior baseline unresolved'
    active=jobs/'active.json'
    if active.exists():
        old=json.loads(active.read_text());state=jobs/old['run_id']/'driver-status.json'
        assert state.exists() and json.loads(state.read_text())['state']=='complete','Prior native run unresolved'
    job=jobs/REQUEST['run_id']
    assert not job.exists(),'Native job already exists; no resubmission'
    job.mkdir()
    s3=boto3.client('s3',region_name=REQUEST['region'])
    for name,item in REQUEST['files'].items():
        path=job/name
        s3.download_file(REQUEST['bucket'],item['key'],str(path))
        assert hashlib.sha256(path.read_bytes()).hexdigest()==item['sha256'],'Staged native job file differs'
    active.write_text(json.dumps({'run_id':REQUEST['run_id']}))
    command=['systemd-run','--unit=sebs-native-'+REQUEST['run_id'],'--collect',
        '--property=StandardOutput=append:'+str(job/'supervisor.log'),
        '--property=StandardError=append:'+str(job/'supervisor.log'),
        '/opt/sebs-overhead/control/bin/python',str(job/'worker.py'),str(job)]
    subprocess.run(command,check=True)
print('Native SeBS CLI job started; use status and collect. Do not resubmit.',flush=True)
'''


def run_context(directory,run_id,session=None):
    if not RUN_ID.fullmatch(run_id):raise ValueError('Use a lowercase run ID with letters/digits/hyphens, maximum 40 characters')
    directory,plan,client=live_context(directory,session)
    return directory,plan,client,directory/'native-sebs/runs'/run_id


def start(directory,run_id,repetitions=3,session=None):
    directory,plan,client,job=run_context(directory,run_id,session)
    if job.exists():
        print('Run already recorded. Use status/collect; do not resubmit.')
        return
    local=directory/'native-sebs'
    readiness=read(local/'ready.json')
    if readiness.get('status')!='ready' or readiness.get('native_check',{}).get('status')!='ATTACHMENT_READY':
        raise ValueError('Native SeBS coordinator is not ready')
    config=read(local/'config.json');attachment=read(local/'attachment.json')
    config['experiments']['sql-parallel']['repetitions']=repetitions
    from sebs.experiments.sql_parallel import schedule,validate_settings
    checked=validate_settings(config['experiments']['sql-parallel'])
    cases=schedule(checked)
    lam=client('lambda')
    live=lam.get_function_configuration(FunctionName=plan['function'])
    if live['CodeSha256']!=attachment['code_sha256'] or live['MemorySize']!=checked['memory']:
        raise ValueError('Native Lambda package/allocation changed')
    limit=lam.get_account_settings()['AccountLimit']
    reserved=lam.get_function_concurrency(FunctionName=plan['function']).get('ReservedConcurrentExecutions')
    budget=reserved if reserved is not None else limit['UnreservedConcurrentExecutions']
    if max(checked['workers'])>min(budget,attachment['concurrency_budget']):
        raise ValueError('Worker count exceeds live or attached concurrency budget')
    prepared=read(local/'prepare.json')
    source=local/'source.tar.gz'
    if hashlib.sha256(source.read_bytes()).hexdigest()!=prepared['request']['files']['source.tar.gz']['sha256']:
        raise ValueError('Prepared source snapshot differs')
    with tarfile.open(source,'r:gz') as archive:
        members={item.name:hashlib.sha256(archive.extractfile(item).read()).hexdigest()
                 for item in archive.getmembers() if item.isfile()}
    installation=read(directory/'install.json')
    bucket=installation['bucket']
    report_prefix='reports/sql-parallel-native/'+run_id+'/'
    settings={'run_id':run_id,'region':plan['region'],'bucket':bucket,'report_prefix':report_prefix,
              'source_members':members,'cases':cases,'workers':checked['workers'],
              'native_experiment':'SqlParallel','native_trigger':'LibraryTrigger',
              'source_sha256':prepared['request']['files']['source.tar.gz']['sha256'],
              'scope':'Native SeBS CLI on AWS cloud driver; SF10 parallel Lambda and single-Lambda control',
              's3_cost_note':'Supervisor progress uploads are separate instrumentation, not query S3 traffic'}
    job.mkdir(parents=True)
    save(job/'config.json',config);save(job/'attachment.json',attachment);save(job/'job.json',settings)
    worker=Path(__file__).with_name('parallel_sebs_worker.py')
    files={name:(job/name).read_bytes() for name in ['config.json','attachment.json','job.json']}
    files['worker.py']=worker.read_bytes()
    prefix='artifacts/sql-parallel-native/'+run_id+'/'
    request={'run_id':run_id,'region':plan['region'],'bucket':bucket,'files':{
        name:{'key':prefix+name,'sha256':hashlib.sha256(body).hexdigest()} for name,body in files.items()}}
    save(job/'submission.json',{'state':'staging','request':request})
    s3=client('s3')
    for name,body in files.items():s3.put_object(Bucket=bucket,Key=prefix+name,Body=body)
    program='import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+NATIVE_LAUNCH
    command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
    save(job/'submission.json',{'state':'submitting','request':request})
    response=client('ssm').send_command(InstanceIds=[plan['resources']['Driver']],
        DocumentName='AWS-RunShellScript',Parameters={'commands':[command],'executionTimeout':['120']})
    save(job/'submission.json',{'state':'submitted','command_id':response['Command']['CommandId'],'request':request})
    print('Native SeBS run submitted:',response['Command']['CommandId'])
    print('Queries:',checked['queries'],'workers:',checked['workers'],'complete-query executions:',len(cases))
    print('Expected duration: approximately 10–25 minutes. AWS usage applies. Do not resubmit.')


def run_status(directory,run_id,session=None):
    directory,plan,client,job=run_context(directory,run_id,session)
    submitted=read(job/'submission.json');settings=read(job/'job.json')
    result=client('ssm').get_command_invocation(CommandId=submitted['command_id'],InstanceId=plan['resources']['Driver'])
    print('Native launch dispatch:',result['Status'])
    if result['Status'] in ('Failed','Cancelled','TimedOut'):
        print(result.get('StandardOutputContent','')[-2500:],result.get('StandardErrorContent','')[-2500:])
    s3=client('s3')
    for key in ['driver-status.json','sql-parallel/status.json']:
        try:
            response=s3.get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+key)
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
            print(key,'not published yet; do not resubmit.')
            continue
        data=json.loads(response['Body'].read())
        save(job/'status'/key,data)
        print(key,json.dumps(data,indent=2))


def collect(directory,run_id,session=None):
    directory,plan,client,job=run_context(directory,run_id,session)
    settings=read(job/'job.json');target=job/'collected';target.mkdir(exist_ok=True)
    names=['driver-status.json','cli.log','sql-parallel/status.json','sql-parallel/trace.json',
           'sql-parallel/tasks.json','sql-parallel/runs.json','sql-parallel/invocations.json',
           'sql-parallel/task-journal.jsonl','out.log']
    count=0
    for name in names:
        try:
            response=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name)
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
            print('Not published:',name)
            continue
        path=target/name;path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(response['Body'].read());count+=1
    print('Collected',count,'native result files:',target,'; no SQL submitted.')
    return target


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['prepare','refresh','status','start','collect'])
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--workers',type=int,nargs='+',default=None)
    parser.add_argument('--run-id')
    parser.add_argument('--repetitions',type=int,default=3)
    args=parser.parse_args()
    if args.command=='prepare':prepare(args.state_dir,args.workers)
    elif args.command=='refresh':prepare(args.state_dir,args.workers,refresh=True)
    elif args.command=='start':
        if not args.run_id:parser.error('start requires --run-id')
        start(args.state_dir,args.run_id,args.repetitions)
    elif args.command=='collect':
        if not args.run_id:parser.error('collect requires --run-id')
        collect(args.state_dir,args.run_id)
    elif args.run_id:run_status(args.state_dir,args.run_id)
    else:status(args.state_dir)


if __name__=='__main__':main()

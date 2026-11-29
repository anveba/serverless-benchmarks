"""Explicit cloud-driver replay of whole-query EC2 and native Lambda baselines."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shlex
from statistics import mean, median

from evaluation.sql.parallel_ec2 import live_context, read, save
from evaluation.sql.parallel_ec2_replay_worker import rows_match, schedule

RUN_ID=re.compile(r'[a-z][a-z0-9-]{0,39}')


def expected_answers(plan):
    answers, sources = {}, []
    for source in plan['sources']:
        path=Path(source['directory'])/'runs.json'
        if hashlib.sha256((path.parent/'trace.json').read_bytes()).hexdigest()!=source['trace_sha256']:
            raise ValueError('Reference trace changed after preflight')
        for run in read(path):
            if run.get('valid') is not True or run['mode']!='single':continue
            query=run['query']
            if query not in ('q6','q1','q12'):continue
            rows=run['rows']
            if query in answers and not rows_match(rows,answers[query]):
                raise ValueError('Previously validated reference answers disagree')
            answers[query]=rows
        sources.append({'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
    if set(answers)!={'q6','q1','q12'}:
        raise ValueError('Missing previously validated SF10 answers')
    return answers,sources


LAUNCH=r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
import boto3
root=Path('/opt/sebs-parallel')
assert hashlib.sha256((root/'config.json').read_bytes()).hexdigest()==REQUEST['config_sha256'],'Driver config differs'
jobs=root/'jobs';jobs.mkdir(exist_ok=True)
with (jobs/'.submit-lock').open('a') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    active=jobs/'active.json'
    if active.exists():
        previous=json.loads(active.read_text());status=jobs/previous['run_id']/'status.json'
        assert status.exists() and json.loads(status.read_text())['state']=='complete','Previous job is unresolved; do not resubmit'
    job=jobs/REQUEST['run_id']
    assert not job.exists(),'Job directory already exists; no replay'
    job.mkdir()
    s3=boto3.client('s3',region_name=REQUEST['region'])
    for name,item in REQUEST['files'].items():
        path=job/name
        s3.download_file(REQUEST['bucket'],item['key'],str(path))
        assert hashlib.sha256(path.read_bytes()).hexdigest()==item['sha256'],'Staged file differs'
    active.write_text(json.dumps({'run_id':REQUEST['run_id']}))
    command=['systemd-run','--unit=sebs-parallel-baseline-'+REQUEST['run_id'],'--collect',
        '--property=StandardOutput=append:'+str(job/'run.log'),
        '--property=StandardError=append:'+str(job/'run.log'),
        '/opt/sebs-overhead/control/bin/python',str(job/'runner.py'),str(job)]
    subprocess.run(command,check=True)
print('Whole-query paired baseline started; use status, then collect. Do not resubmit.',flush=True)
'''


def context(directory, run_id, session=None):
    if not RUN_ID.fullmatch(run_id):
        raise ValueError('Use a lowercase alphanumeric/hyphen run ID, maximum 40 characters')
    directory, plan, client=live_context(directory,session)
    return directory, plan, client, directory/'runs'/run_id


def start(directory, run_id, repetitions=3, session=None):
    cases=schedule(repetitions)
    directory,plan,client,job=context(directory,run_id,session)
    if job.exists():
        print('Run already recorded; use status/collect, do not resubmit.')
        return
    readiness=read(directory/'installation-status.json')
    if not readiness.get('all_ready'):
        raise ValueError('Run install-status and require both applications ready before SQL')
    expected,sources=expected_answers(plan)
    receipt=read(directory/'install.json')
    s3=client('s3')
    config_body=s3.get_object(Bucket=receipt['bucket'],Key=receipt['prefix']+'/config-driver.json')['Body'].read()
    config=json.loads(config_body)
    if (config['input']!=plan['input'] or config['package_sha256']!=plan['package_sha256'] or
            config['settings']!=plan['settings']):
        raise ValueError('Frozen driver config differs from preflight')
    live=client('lambda').get_function_configuration(FunctionName=plan['function'])
    if live['CodeSha256']!=plan['lambda_code_sha256'] or live['MemorySize']!=plan['settings']['memory']:
        raise ValueError('Lambda changed after preflight')
    worker=Path(__file__).with_name('parallel_ec2_replay_worker.py')
    worker_body=worker.read_bytes()
    prefix='artifacts/sql-parallel-runs/'+run_id+'/'
    report_prefix='reports/sql-parallel-runs/'+run_id+'/'
    settings={'run_id':run_id,'cases':cases,'expected':expected,'reference_sources':sources,
              'region':plan['region'],'bucket':receipt['bucket'],'report_prefix':report_prefix,
              'input_identity':config['input_identity'],'package_sha256':plan['package_sha256'],
              'repetitions':repetitions,'warmup':False,'automatic_retries':False,
              'scope':'One complete query per request; serial EC2/Lambda pairs from the same cloud driver',
              'coordinator_note':'Separate cloud-driver study; do not pool client latencies with earlier WSL coordinator runs.'}
    settings_body=json.dumps(settings,indent=2).encode()
    job.mkdir(parents=True)
    save(job/'settings.json',settings)
    request={'run_id':run_id,'region':plan['region'],'bucket':receipt['bucket'],
             'config_sha256':hashlib.sha256(config_body).hexdigest(),'files':{
                 'settings.json':{'key':prefix+'settings.json','sha256':hashlib.sha256(settings_body).hexdigest()},
                 'runner.py':{'key':prefix+'runner.py','sha256':hashlib.sha256(worker_body).hexdigest()}}}
    save(job/'submission.json',{'state':'preparing','request':request})
    s3.put_object(Bucket=receipt['bucket'],Key=prefix+'settings.json',Body=settings_body)
    s3.put_object(Bucket=receipt['bucket'],Key=prefix+'runner.py',Body=worker_body)
    program='import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+LAUNCH
    command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
    save(job/'submission.json',{'state':'submitting','request':request})
    response=client('ssm').send_command(InstanceIds=[plan['resources']['Driver']],
        DocumentName='AWS-RunShellScript',Parameters={'commands':[command],'executionTimeout':['120']})
    command_id=response['Command']['CommandId']
    save(job/'submission.json',{'state':'submitted','command_id':command_id,'request':request})
    print('Command ID:',command_id)
    print('Paired baseline submitted:',len(cases),'whole-query executions;',repetitions,'repetitions/query/backend.')
    print('Expected duration: approximately 3–6 minutes. No warmup or automatic retries. Do not resubmit.')


def status(directory, run_id, session=None):
    directory,plan,client,job=context(directory,run_id,session)
    submitted=read(job/'submission.json')
    if submitted.get('command_id'):
        response=client('ssm').get_command_invocation(CommandId=submitted['command_id'],InstanceId=plan['resources']['Driver'])
        print('Submission command:',response['Status'])
        if response['Status'] in ('Failed','Cancelled','TimedOut'):
            print(response.get('StandardOutputContent','')[-2000:])
            print(response.get('StandardErrorContent','')[-2000:])
    settings=read(job/'settings.json')
    try:
        response=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+'status.json')
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Worker status not published yet. Inspect the recorded submission; do not resubmit.')
        return
    result=json.loads(response['Body'].read())
    save(job/'remote-status.json',result)
    print(json.dumps(result,indent=2))
    return result


def collect(directory, run_id, session=None):
    directory,plan,client,job=context(directory,run_id,session)
    settings=read(job/'settings.json')
    target=job/'collected';target.mkdir(exist_ok=True)
    for name in ['status.json','records.json','environment.json']:
        response=client('s3').get_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name)
        (target/name).write_bytes(response['Body'].read())
    print('Collected 3 result files:',target,'; no SQL submitted.')
    return target


def summarize(directory, run_id):
    if not RUN_ID.fullmatch(run_id):raise ValueError('Invalid run ID')
    job=Path(directory)/'runs'/run_id
    records=read(job/'collected/records.json')
    state=read(job/'collected/status.json')
    if (state['state']!='complete' or state['valid']!=state['total'] or
            len(records)!=state['total'] or any(not r['valid'] or r['failure'] for r in records)):
        raise ValueError('Comparison incomplete or invalid; inspect saved records')
    rows=[]
    for query in ['q6','q1','q12']:
        for backend in ['ec2','lambda']:
            selected=[r for r in records if r['backend']==backend and r['query']==query]
            measurements=[r['response']['measurement']['queries'][query] for r in selected]
            row={'query':query,'backend':backend,'n':len(selected),
                 'mean_s':mean(r['client_s'] for r in selected),'median_s':median(r['client_s'] for r in selected),
                 'connect_ms':mean(m['connect_time'] for m in measurements)/1000,
                 'setup_ms':mean(m['setup_time'] for m in measurements)/1000,
                 'sql_ms':mean(m['query_time'] for m in measurements)/1000}
            flags=[r.get('cold_start') for r in selected] if backend=='lambda' else [r.get('first_request') for r in selected]
            steady=[r for r,flag in zip(selected,flags) if flag is False]
            row.update(startup_observations=sum(f is True for f in flags),unknown_startup=sum(f is None for f in flags),
                       steady_n=len(steady),steady_mean_s=mean(r['client_s'] for r in steady) if steady else None)
            if backend=='lambda':
                meters=[r.get('provider_metrics',{}) for r in selected]
                row['billed_GB_seconds']=sum(m['gb_seconds'] for m in meters) if all(m.get('available') for m in meters) else None
            rows.append(row)
            steady_text=f"{row['steady_mean_s']:.3f}s" if steady else 'n/a'
            print(f"{query} {backend:6} valid={len(selected)}/{len(selected)} mean={row['mean_s']:.3f}s "
                  f"SQL={row['sql_ms']/1000:.3f}s startup={row['startup_observations']} "
                  f"steady_n={len(steady)} steady_mean={steady_text}")
    save(job/'comparison-summary.json',{'rows':rows,
        'note':'Cloud-driver whole-query baseline. EC2 startup means first service request; Lambda startup means reported cold. '
               'These are distinct conditions. Data cache state is not controlled. '
               'Native Lambda usage is separate from EC2 allocation, coordinator and S3 costs.'})
    print('Saved:',job/'comparison-summary.json')
    return rows


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['start','status','collect','summarize'])
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--run-id',required=True)
    parser.add_argument('--repetitions',type=int,default=3)
    args=parser.parse_args()
    if args.command=='start':start(args.state_dir,args.run_id,args.repetitions)
    elif args.command=='status':status(args.state_dir,args.run_id)
    elif args.command=='collect':collect(args.state_dir,args.run_id)
    else:summarize(args.state_dir,args.run_id)


if __name__=='__main__':main()

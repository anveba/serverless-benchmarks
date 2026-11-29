"""Stage/collect a three-query S3 diagnostic on the existing owned EC2 server."""
import argparse
import base64
from datetime import datetime, timezone
import hashlib
import inspect
import json
from pathlib import Path
import re
import shlex
from zipfile import ZipFile

from evaluation.sql.parallel_ec2 import live_context, read, save
from evaluation.sql.parallel_ec2_replay import expected_answers
from evaluation.sql.parallel_ec2_replay_worker import rows_match

RUN_ID = re.compile(r'[a-z][a-z0-9-]{0,39}')
FILES = ['status.json', 'records.json', 'environment.json']

REMOTE = r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
from zipfile import ZipFile
import boto3
root=Path('/opt/sebs-parallel/ec2-s3');root.mkdir(exist_ok=True)
lock=(root/'.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
job=root/REQUEST['run_id']
assert not job.exists(),'Diagnostic already recorded; no resubmission'
job.mkdir()
s3=boto3.client('s3',region_name=REQUEST['region'])
status={'state':'preparing','completed':0,'total':3,'automatic_retries':False}
try:
    for name,item in REQUEST['files'].items():
        s3.download_file(REQUEST['bucket'],item['key'],str(job/name))
        assert hashlib.sha256((job/name).read_bytes()).hexdigest()==item['sha256'],'Artifact differs'
    settings=json.loads((job/'settings.json').read_text())
    for item in settings['input_objects']:
        head=s3.head_object(Bucket=settings['input']['bucket']['bucket'],Key=item['key'])
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Input changed'
        if item.get('version_id'):assert head.get('VersionId')==item['version_id'],'Input version changed'
    with ZipFile(job/'package.zip') as archive:
        assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in archive.namelist()),'Unsafe package'
        archive.extractall(job/'package')
    assert subprocess.run(['docker','image','inspect',settings['image']],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0,'Pinned image unavailable'
    status.update(state='running',note='isolated container; three serial queries')
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_prefix']+'status.json',Body=json.dumps(status).encode())
    command=['docker','run','--rm','--platform','linux/amd64','--network','host',
        '--cpus','2','--memory',str(settings['allocation']['memory'])+'m',
        '--memory-swap',str(settings['allocation']['memory'])+'m',
        '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','AWS_DEFAULT_REGION='+REQUEST['region'],
        '--mount','type=bind,src='+str(job)+',dst='+str(job),
        '-w',str(job/'package'),settings['image'],str(job/'worker.py'),str(job)]
    with (job/'container.log').open('w') as output:
        result=subprocess.run(command,stdout=output,stderr=subprocess.STDOUT)
    status=json.loads((job/'status.json').read_text()) if (job/'status.json').exists() else {'state':'failed','error_type':'ContainerFailure'}
    if result.returncode:status['state']='failed'
except BaseException as error:
    status.update(state='failed',error_type=type(error).__name__,error='Preparation/execution failed; no automatic resubmission')
finally:
    (job/'status.json').write_text(json.dumps(status,indent=2))
    for name in ['status.json','records.json','environment.json']:
        path=job/name
        if path.exists():s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_prefix']+name,Body=path.read_bytes())
print(json.dumps(status),flush=True)
if status['state']!='complete':raise SystemExit(1)
'''


def context(directory, run_id, session=None):
    if not RUN_ID.fullmatch(run_id): raise ValueError('Use lowercase letters/digits/hyphens, maximum 40 characters')
    directory, plan, client = live_context(directory, session)
    return directory, plan, client, directory / 'ec2-s3' / run_id


def require_idle(directory, client):
    # Check the remote status of tracked cloud jobs; do not trust a stale local copy.
    for pattern in ['native-sebs/runs/*/job.json', 'runs/*/settings.json']:
        for path in directory.glob(pattern):
            settings = read(path)
            key = 'driver-status.json' if path.name == 'job.json' else 'status.json'
            result = client('s3').get_object(Bucket=settings['bucket'], Key=settings['report_prefix'] + key)
            if json.loads(result['Body'].read()).get('state') != 'complete':
                raise ValueError('A tracked cloud run is unresolved: ' + str(path.parent))


def start(directory, run_id, cache, diagnostic, session=None):
    directory, plan, client, job = context(directory, run_id, session)
    if job.exists():
        print('Diagnostic already recorded; use status/collect. Do not resubmit.')
        return
    trace = read(Path(diagnostic) / 'trace.json')
    if read(Path(diagnostic) / 'status.json')['state'] != 'complete': raise ValueError('Lambda diagnostic is not complete')
    if not trace['settings'].get('s3-accounting'): raise ValueError('Expected an instrumented Lambda diagnostic')
    for key in ['bucket','tables','scale_factor','access_mode']:
        if trace['input'][key] != plan['input'][key]: raise ValueError('Input differs from recorded baseline')
    for key in ['memory','threads','duckdb-memory-mb']:
        if trace['settings'][key] != plan['settings'][key]: raise ValueError('Allocation differs')
    require_idle(directory, client)
    archive = Path(cache) / '710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
    body = archive.read_bytes(); sha = hashlib.sha256(body).hexdigest()
    live = client('lambda').get_function_configuration(FunctionName=plan['function'])
    if (live['CodeSha256'] != base64.b64encode(bytes.fromhex(sha)).decode()
            or live['MemorySize'] != trace['settings']['memory']): raise ValueError('Cached diagnostic package differs from Lambda')
    with ZipFile(archive) as bundle:
        if (b's3_requests' not in bundle.read('function/function.py')
                or b'request_accounting' not in bundle.read('function/storage.py')):
            raise ValueError('Cached package lacks request accounting')
    expected, sources = expected_answers(plan)
    worker = Path(__file__).with_name('parallel_ec2_s3_worker.py').read_text()
    worker += '\n'  # Insert the established answer comparator before the entrypoint.
    worker = worker.replace("if __name__ == '__main__':", inspect.getsource(rows_match) + "\n\nif __name__ == '__main__':")
    settings = {'region':plan['region'], 'input':trace['input'], 'input_objects':plan['input_objects'],
                'allocation':{k:plan['settings'][k] for k in ['memory','threads','duckdb-memory-mb']}, 'package_sha256':sha, 'image':plan['container_image'],
                'expected':expected, 'reference_sources':sources,
                'scope':'Three EC2 S3 diagnostic queries; separate from original baseline timings'}
    prefix = 'artifacts/sql-parallel-ec2-s3/' + run_id + '/'
    request = {'run_id':run_id, 'region':plan['region'], 'bucket':plan['artifact_bucket'],
               'report_prefix':'reports/sql-parallel-ec2-s3/' + run_id + '/', 'files':{}}
    job.mkdir(parents=True)
    save(job/'settings.json',settings)
    files = {'settings.json':(job/'settings.json').read_bytes(), 'package.zip':body, 'worker.py':worker.encode()}
    for name, value in files.items():
        request['files'][name] = {'key':prefix+name, 'sha256':hashlib.sha256(value).hexdigest()}
    save(job/'submission.json',{'state':'staging','request':request})
    for name, value in files.items(): client('s3').put_object(Bucket=request['bucket'],Key=prefix+name,Body=value)
    program = 'import json\nREQUEST=json.loads(' + repr(json.dumps(request)) + ')\n' + REMOTE
    command = shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
    save(job/'submission.json',{'state':'submitting','request':request})
    result = client('ssm').send_command(InstanceIds=[plan['resources']['Server']], DocumentName='AWS-RunShellScript',
        Parameters={'commands':[command],'executionTimeout':['600']})
    save(job/'submission.json',{'state':'submitted','command_id':result['Command']['CommandId'],'request':request})
    print('Command ID:',result['Command']['CommandId'])
    print('Three EC2 diagnostic queries submitted. Expected 2–4 minutes. AWS usage applies. Do not resubmit.')


def status(directory, run_id, session=None):
    directory, plan, client, job = context(directory, run_id, session)
    submission = read(job/'submission.json')
    result = client('ssm').get_command_invocation(CommandId=submission['command_id'],InstanceId=plan['resources']['Server'])
    print('Dispatch:',result['Status'])
    request = submission['request']
    try:
        body = client('s3').get_object(Bucket=request['bucket'],Key=request['report_prefix']+'status.json')['Body'].read()
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'): raise
        print('Status not yet published; do not resubmit.');return
    data = json.loads(body);save(job/'remote-status.json',data)
    print(json.dumps(data,indent=2))


def collect(directory, run_id, session=None):
    directory, plan, client, job = context(directory, run_id, session)
    request = read(job/'submission.json')['request']
    target = job/'collected';target.mkdir(exist_ok=True)
    for name in FILES:
        body = client('s3').get_object(Bucket=request['bucket'],Key=request['report_prefix']+name)['Body'].read()
        (target/name).write_bytes(body)
    print('Collected:',target,'; no queries submitted.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['start','status','collect'])
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--run-id',default='ec2-s3-01')
    parser.add_argument('--cache',type=Path,default=Path('cache-sql-parallel-aws'))
    parser.add_argument('--diagnostic',type=Path,default=Path('results/sql-parallel-aws-s3-01/sql-parallel'))
    args = parser.parse_args()
    if args.command == 'start': start(args.state_dir,args.run_id,args.cache,args.diagnostic)
    elif args.command == 'status': status(args.state_dir,args.run_id)
    else: collect(args.state_dir,args.run_id)


if __name__ == '__main__': main()

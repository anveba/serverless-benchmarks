"""Whole-query S3 diagnostics for the existing 16/32-vCPU VMs; no new resources."""
from datetime import datetime,timezone
import argparse
import fcntl
import hashlib
import inspect
import json
from pathlib import Path
import re
import shlex

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_vertical_provision import context,owned_stack
from evaluation.sql.parallel_ec2_vertical_run import aggregate_health,submit,wait_command
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from evaluation.sql.parallel_ec2_cluster_s3 import control_read
from evaluation.sql.parallel_s3_report import request_counts
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs
from evaluation.sql.parallel_ec2_s3 import require_idle

REMOTE=r'''
import fcntl,hashlib,json,subprocess,urllib.request
from pathlib import Path
import boto3
root=Path(REQUEST['root']);base=Path('/opt/sebs-vertical-s3')/REQUEST['owner'];base.mkdir(parents=True,exist_ok=True)
lock=(base/'.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
job=base/REQUEST['run_id'];job.mkdir(exist_ok=False)
s3=boto3.client('s3',region_name=REQUEST['region'])
state={'state':'preparing','completed':0,'valid':0,'total':15,'automatic_retries':False};records=[];environment={}
def checkpoint():
    for name,data in [('status.json',state),('records.json',records),('environment.json',environment)]:
        (job/name).write_text(json.dumps(data,indent=2))
        s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_prefix']+name,Body=(job/name).read_bytes())
try:
    for name,item in REQUEST['files'].items():
        s3.download_file(REQUEST['bucket'],item['key'],str(job/name))
        assert hashlib.sha256((job/name).read_bytes()).hexdigest()==item['sha256'],'Artifact changed'
    settings=json.loads((job/'settings.json').read_text());config=json.loads((root/'config.json').read_text())
    assert hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest()==settings['health']['config_sha256'],'Config changed'
    token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def health():
        req=urllib.request.Request('http://'+config['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(req,timeout=10) as response:data=json.load(response)
        assert data.get('status')=='ready' and all(data.get(k)==v for k,v in settings['health'].items()),'Running service changed'
        return data
    environment['before']=health()
    for item in config['input_objects']:
        head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Frozen input changed'
        if item.get('version_id'):assert head.get('VersionId')==item['version_id'],'Input version changed'
    groups={}
    for profile in settings['profiles']:groups.setdefault(profile['container_memory_mib'],[]).append(profile)
    for index,profiles in enumerate(groups.values()):
        group=job/('memory-'+str(index));group.mkdir()
        data={'root':str(root),'profiles':profiles,'expected':settings['expected'],'config_sha256':settings['health']['config_sha256']}
        (group/'settings.json').write_text(json.dumps(data))
        first=profiles[0];state.update(state='running',current_memory_mib=first['container_memory_mib']);checkpoint()
        command=['docker','run','--rm','--platform','linux/amd64','--network','host',
            '--name','sebs-vertical-s3-'+REQUEST['owner'][:12],
            '--label','sebs.sql.vertical.s3.owner='+REQUEST['owner'],
            '--cpus',str(first['container_cpus']),'--memory',str(first['container_memory_mib'])+'m',
            '--memory-swap',str(first['container_memory_mib'])+'m',
            '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1','-e','AWS_DEFAULT_REGION='+REQUEST['region'],
            '--mount','type=bind,src='+str(root)+',dst='+str(root)+',readonly',
            '--mount','type=bind,src='+str(job)+',dst='+str(job),'-w',str(root/'package'),
            config['container_image'],str(job/'worker.py'),str(group)]
        with (group/'container.log').open('w') as stream:result=subprocess.run(command,stdout=stream,stderr=subprocess.STDOUT,timeout=900)
        group_state=json.loads((group/'status.json').read_text()) if (group/'status.json').exists() else {'state':'failed'}
        if (group/'records.json').exists():records.extend(json.loads((group/'records.json').read_text()))
        state['completed']=len(records);state['valid']=sum(r['valid'] for r in records);checkpoint()
        assert result.returncode==0 and group_state['state']=='complete','Diagnostic container failed; inspect saved records; do not repeat'
    environment['after']=health()
    assert environment['before']['benchmark_queries_submitted']==environment['after']['benchmark_queries_submitted'],'Concurrent service activity'
    assert len(records)==15 and all(r['valid'] for r in records),'Incomplete query coverage'
    state.update(state='complete',current_memory_mib=None)
except BaseException as error:
    state.update(state='failed',error_type=type(error).__name__,error='Diagnostic stopped; no query retried; raw exception omitted')
finally:checkpoint()
print(json.dumps(state),flush=True)
if state['state']!='complete':raise SystemExit(1)
'''


def validate_records(settings,state,records,environment):
    profiles=settings['profiles'];expected={(q,p['name']) for p in profiles for q in ('q6','q1','q12')}
    if (state['state']!='complete' or state['completed']!=len(expected) or state['valid']!=len(expected)
            or len(records)!=len(expected) or {(r['query'],r['profile']['name']) for r in records}!=expected):
        raise ValueError('Incomplete or duplicate vertical diagnostic cases')
    if environment['before']['benchmark_queries_submitted']!=environment['after']['benchmark_queries_submitted']:
        raise ValueError('Concurrent HTTP service queries detected')
    for moment in ('before','after'):
        if any(environment[moment].get(k)!=v for k,v in settings['health'].items()):raise ValueError('Service environment changed')
    rows=[]
    for record in records:
        profile=record['profile'];query=record['query']
        if (profile not in profiles or record['valid'] is not True
                or record['cpu_max']!=str(profile['container_cpus']*100000)+' 100000'
                or record['memory_max']!=str(profile['container_memory_mib']*1024*1024)
                or not rows_match(record['response']['result']['queries'][query],settings['expected'][query])):
            raise ValueError('Query answer, profile or container resource evidence differs')
        counts=request_counts(record['response']['measurement']['queries'][query],include_completed=True)
        if counts['put'] or counts['completed_uploads']:raise ValueError('Unexpected whole-query output uploads')
        rows.append({'query':query,'profile':profile,'diagnostic_n':1,**counts})
    return rows


def run(vertical_dirs,output,run_id,resume=False):
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,39}',run_id):raise ValueError('Invalid run ID')
    output=Path(output);folder=output/run_id
    if folder.exists() and not resume:
        print('Diagnostic already recorded; use resume for receipt recovery. Do not resubmit.');return
    if resume and (not folder.exists() or read(folder/'status.json')['state']!='failed'):
        raise ValueError('Receipt recovery requires an existing failed diagnostic')
    output.mkdir(parents=True,exist_ok=True)
    lock=(output/'.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    targets=[]
    for directory in vertical_dirs:
        directory=Path(directory);frozen=read(directory/'plan.json');scale=Path(frozen['scale_dir'])
        plan,client=context(scale,directory)
        stack=owned_stack(client('cloudformation'),plan)
        if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Owned larger VM is not ready')
        require_previous_runs(scale,client,'main');require_idle(Path(plan['foundation_dir']),client)
        for path in (directory/'runs').glob('*/status.json'):
            state=read(path)
            if state['state']!='complete' or state['valid']!=state['total']:raise ValueError('Performance run is unresolved')
        installation=read(directory/'installation.json');health=aggregate_health(installation['request']['health'],plan['profiles'])
        endpoints={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']}
        if endpoints['InstanceId']!=installation['instance_id'] or endpoints['ServerIp']!=installation['ip']:raise ValueError('Installed target changed')
        settings={'root':installation['request']['root'],'profiles':plan['profiles'],'expected':plan['expected'],
                  'health':health,'input_objects':plan['input_objects'],'package_sha256':plan['package_sha256'],
                  'source_dir':str(directory),'instance_id':installation['instance_id'],'vcpus':plan['vcpus']}
        targets.append((plan,client,settings))
    if {p['vcpus'] for p,c,s in targets}!={16,32}:raise ValueError('Expected the 16- and 32-vCPU experiments')
    folder.mkdir(parents=True,exist_ok=resume)
    state={'state':'running','completed':0,'valid':0,'total':30,'automatic_retries':False,'current':None,
           'started_at':datetime.now(timezone.utc).isoformat()};save(folder/'status.json',state)
    worker=Path(__file__).with_name('parallel_ec2_vertical_s3_worker.py').read_text()
    worker=worker.replace("if __name__=='__main__':",inspect.getsource(rows_match)+"\n\nif __name__=='__main__':")
    try:
        for plan,client,settings in targets:
            name=str(plan['vcpus']);target=folder/name;state['current']=name+'-vCPU';save(folder/'status.json',state)
            if not target.exists():
                target.mkdir();save(target/'settings.json',settings)
            elif read(target/'settings.json')!=settings:raise ValueError('Frozen diagnostic settings changed')
            reports='reports/sql-parallel-vertical-s3/'+plan['owner']+'/'+run_id+'/'
            prefix='artifacts/sql-parallel-vertical-s3/'+plan['owner']+'/'+run_id+'/'
            s3,ssm=client('s3'),client('ssm')
            command_dir=target/'command'
            if command_dir.exists():
                submission=read(command_dir/'submission.json')
                if submission.get('state')!='submitted' or not submission.get('command_id'):
                    raise ValueError('Ambiguous original command; never resubmit it')
                command_id=submission['command_id']
            else:
                files={'worker.py':worker.encode(),'settings.json':(target/'settings.json').read_bytes()}
                request={'owner':plan['owner'],'root':settings['root'],'run_id':run_id,'region':plan['region'],
                         'bucket':plan['artifact_bucket'],'report_prefix':reports,
                         'files':{n:{'key':prefix+n,'sha256':hashlib.sha256(body).hexdigest()} for n,body in files.items()}}
                save(target/'request.json',request)
                for n,body in files.items():s3.put_object(Bucket=plan['artifact_bucket'],Key=prefix+n,Body=body)
                code='REQUEST='+repr(request)+'\n'+REMOTE
                command_id=submit(command_dir,settings['instance_id'],code,ssm,1800)
            print(name+'-vCPU diagnostic command:',command_id,'; 15 complete-query cases.',flush=True)
            dispatch=wait_command(ssm,command_id,settings['instance_id'])
            for filename in ('status.json','records.json','environment.json'):
                body=control_read(lambda filename=filename:s3.get_object(Bucket=plan['artifact_bucket'],Key=reports+filename)['Body'].read())
                (target/filename).write_bytes(body)
            if dispatch!='Success':raise ValueError('Diagnostic command failed; retain all attempts')
            rows=validate_records(settings,read(target/'status.json'),read(target/'records.json'),read(target/'environment.json'))
            save(target/'request-counts.json',{'rows':rows,'scope':'Request diagnostic only; profiling, startup and control overhead are not performance timings'})
            state['completed']+=15;state['valid']+=15;save(folder/'status.json',state)
            print(name+'-vCPU diagnostics: 15/15 validated; request counters reconciled.',flush=True)
        state.update(state='complete',current=None,finished_at=datetime.now(timezone.utc).isoformat())
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Stopped; use receipt recovery only; no query retried')
        raise
    finally:save(folder/'status.json',state)
    print('Saved:',folder)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['run','resume','status'])
    parser.add_argument('--vertical-16-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-vertical-paid'))
    parser.add_argument('--vertical-32-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-vertical-32'))
    parser.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-vertical-s3'))
    parser.add_argument('--run-id',default='vertical-s3-01')
    args=parser.parse_args()
    if args.command=='status':print(json.dumps(read(args.output_dir/args.run_id/'status.json'),indent=2))
    else:run([args.vertical_16_dir,args.vertical_32_dir],args.output_dir,args.run_id,resume=args.command=='resume')


if __name__=='__main__':main()

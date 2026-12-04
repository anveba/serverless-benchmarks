"""Receipt-backed native SeBS jobs on the existing Azure cloud coordinator."""
import argparse
from datetime import datetime,timezone
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile

from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_publish import attachment
from evaluation.sql.parallel_azure_safety import timestamp,scope
from sebs.azure.control import AzureControl

ROOT=Path(__file__).resolve().parents[2]


def blobs(cli,plan):
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    return BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key)


def stage(cli,plan,folder,run_id,settings,files):
    owned(cli,plan)
    if not re.fullmatch('[a-z0-9][a-z0-9-]{0,39}',run_id):raise ValueError('Invalid run ID')
    target=folder/'jobs'/run_id
    if target.exists():raise ValueError('Job already staged; use status/collect, never resubmit')
    if timestamp(json.loads((folder/'safety-before-driver.json').read_text())['hard_stop_utc'])<=datetime.now(timezone.utc):raise ValueError('Guarded runtime expired')
    target.mkdir(parents=True)
    settings=dict(settings,run_id=run_id,code_account=plan['code_account'],data_account=plan['data_account'],report_prefix='jobs/'+run_id+'/')
    save(target/'settings.json',settings)
    files=dict(files,**{'settings.json':json.dumps(settings,indent=2).encode(),
                     'worker.py':(ROOT/'evaluation/sql/parallel_azure_job_worker.py').read_bytes()})
    payload=io.BytesIO()
    with tarfile.open(fileobj=payload,mode='w:gz') as archive:
        for name,data in files.items():
            if name not in ('settings.json','worker.py','attachment.json','config.json'):raise ValueError('Unsupported job artifact')
            (target/name).write_bytes(data);item=tarfile.TarInfo(name);item.mode=0o600;item.size=len(data);archive.addfile(item,io.BytesIO(data))
    body=payload.getvalue();sha=hashlib.sha256(body).hexdigest();key='jobs/'+run_id+'/'+sha+'.tgz'
    client=blobs(cli,plan)
    client.get_blob_client('artifacts',key).upload_blob(body,overwrite=False,metadata={'sebs_sha256':sha})
    image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
    request={'run_id':run_id,'key':key,'sha256':sha,'account':plan['code_account'],'image':image,'runtime_seconds':settings.get('driver_runtime_s',2400)}
    script="python3 - <<'SEBS_START_JOB'\nCONFIG="+repr(request)+'\n'+LAUNCH+'\nSEBS_START_JOB'
    save(target/'submission.json',{'state':'submitting','request':request,'recorded_at':datetime.now(timezone.utc).isoformat()})
    response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',plan['driver_name'],
        '--command-id','RunShellScript','--scripts',script])
    save(target/'submission-response.json',response)
    for row in response.get('value',[]):print(row.get('message',''))
    print('Job dispatch recorded:',run_id,'; inspect status, do not resubmit.')


LAUNCH=r'''
import fcntl,hashlib,io,json,subprocess,tarfile
from pathlib import Path
from urllib.request import Request,build_opener,ProxyHandler
from urllib.parse import urlencode
from datetime import datetime,timedelta,timezone
root=Path('/opt/sebs-parallel');jobs=root/'jobs';jobs.mkdir(exist_ok=True)
guard=json.loads((root/'watchdog.json').read_text());hard=datetime.fromisoformat(guard['hard_stop_utc']);now=datetime.now(timezone.utc)
if hard<=now+timedelta(minutes=15):raise ValueError('Insufficient guarded runtime for a new job')
if type(CONFIG.get('runtime_seconds')) is not int or not 60<=CONFIG['runtime_seconds']<=7200:raise ValueError('Invalid job runtime')
CONFIG['runtime_seconds']=min(CONFIG['runtime_seconds'],int((hard-now).total_seconds())-60)
guard['lease_until_utc']=min(hard,now+timedelta(minutes=60)).isoformat()
temporary=root/'lease.json.tmp';temporary.write_text(json.dumps(guard));temporary.replace(root/'lease.json')
lock=(jobs/'.submit-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
active=jobs/'active.json'
if active.exists():
    previous=json.loads(active.read_text())['run_id'];status=jobs/previous/'driver-status.json'
    previous_state=json.loads(status.read_text()).get('state') if status.exists() else None
    acknowledged=jobs/('acknowledged-failure-'+previous+'.json')
    reviewed_failed=previous_state=='failed' and acknowledged.exists() and json.loads(acknowledged.read_text()).get('run_id')==previous
    if previous_state!='complete' and not reviewed_failed:raise ValueError('Previous job is not complete or explicitly reviewed; inspect without resubmitting')
job=jobs/CONFIG['run_id']
if job.exists():raise ValueError('Remote job already recorded; no resubmission')
job.mkdir()
opener=build_opener(ProxyHandler({}));query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
with opener.open(Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:token=json.load(response)['access_token']
with opener.open(Request('https://'+CONFIG['account']+'.blob.core.windows.net/artifacts/'+CONFIG['key'],headers={'Authorization':'Bearer '+token,'x-ms-version':'2021-12-02'}),timeout=60) as response:body=response.read()
if hashlib.sha256(body).hexdigest()!=CONFIG['sha256']:raise ValueError('Job artifact hash differs')
with tarfile.open(fileobj=io.BytesIO(body),mode='r:gz') as archive:
    if any(m.name not in ('settings.json','worker.py','attachment.json','config.json') for m in archive.getmembers()):raise ValueError('Unexpected job artifact')
    archive.extractall(job,filter='data')
active.write_text(json.dumps({'run_id':CONFIG['run_id']}))
command=['systemd-run','--unit','sebs-job-'+CONFIG['run_id'],'--collect','--property=RuntimeMaxSec='+str(CONFIG['runtime_seconds']),
    'docker','run','--rm','--name','sebs-job-'+CONFIG['run_id'],'--network','host','--env-file',str(root/'private.env'),
    '-e','PYTHONPATH=/study/coordinator-extra:/study/coordinator-site:/study/repo:/study/runtime','-v',str(root)+':/study',CONFIG['image'],
    'python','/study/jobs/'+CONFIG['run_id']+'/worker.py','/study/jobs/'+CONFIG['run_id']]
subprocess.run(command,check=True)
print(json.dumps({'state':'dispatched','run_id':CONFIG['run_id'],'automatic_retries':False}))
'''


def native(cli,plan,folder,run_id,diagnostic=False,query=None,mode=None,workers=None,cohort=False):
    recovery=plan.get('billing_recovery')
    evidence=Path(recovery['source']) if recovery else folder
    capacity=json.loads((evidence/'capacity-report.json').read_text())
    cleanup=json.loads((evidence/'capacity-cleanup.json').read_text())
    if recovery and (not cohort or diagnostic or query):raise ValueError('Recovery supports only its frozen billing cohort')
    if capacity.get('capacity_32_observed') is not True or cleanup.get('all_absent') is not True:
        raise ValueError('Verify capacity and remove its temporary app before benchmark runs')
    config=json.loads((ROOT/'configs/sql-parallel-azure.example.json').read_text())
    config['deployment']['azure']['credentials']['subscription_id']=plan['subscription']
    settings=config['experiments']['sql-parallel']
    if diagnostic:settings.update(profile=True,**{'blob-accounting':True,'repetitions':1})
    if query:
        if query not in ('q6','q1','q12') or mode not in ('single','parallel') or workers not in (1,2,4,8,16,32):raise ValueError('Invalid isolated cell')
        settings.update(queries=[query],workers=[workers],variants=[{'mode':mode,'workers':workers}])
    attach=attachment(plan,folder,32)
    public=cli.run(['network','public-ip','show','--resource-group',plan['resource_group'],'--name',plan['driver_name']+'-ip'])['ipAddress']
    uri=scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']+'/config/web?api-version=2024-04-01'
    cli.document(['rest','--method','patch','--uri',uri],{'properties':{'ipSecurityRestrictionsDefaultAction':'Deny',
        'ipSecurityRestrictions':[{'name':'cloud-driver','action':'Allow','priority':100,'ipAddress':public+'/32'}]}})
    members={}
    with tarfile.open(folder/'private/source.tar.gz','r:gz') as archive:
        for member in archive.getmembers():
            if member.isfile():members[member.name]=hashlib.sha256(archive.extractfile(member).read()).hexdigest()
    job={'mode':'native-cohort' if cohort else 'native','source_members':members,'wall_timeout_s':1800,'measurement_use':'Blob diagnostic' if diagnostic else 'profile-off performance',
        'native_experiment':'SqlParallel','native_trigger':'HTTPTrigger'}
    if cohort:
        if recovery:
            if hashlib.sha256((Path(recovery['source'])/'plan.json').read_bytes()).hexdigest()!=recovery['source_plan_sha256']:raise ValueError('Original frozen plan changed')
            job.update(baseline_expected_executions=0,meter_anchor_unix=int(datetime.fromisoformat(json.loads((folder/'function-hosting.json').read_text())['checked_at']).timestamp()//60)*60,
                driver_runtime_s=5100,measurement_use='Eight missing native-meter billing cells only; no primary performance rerun',cells=recovery['cells'])
        else:
            previous=[];expected_count=0
            for name in ('functions-scaling-32-01','functions-blob-32-02'):
                source=folder/'jobs'/name/'collected'
                state=json.loads((source/'driver-status.json').read_text())
                if state['state']!='complete':raise ValueError('Collect every prior Function campaign before the billing cohort')
                tasks=json.loads((source/'output/sql-parallel/tasks.json').read_text())
                if any(t['failure'] for t in tasks):raise ValueError('Prior Function tasks contain failures')
                expected_count+=len(tasks);previous.append(datetime.fromisoformat(state['started_at']).timestamp())
            extra=json.loads((folder/'function-failed-executions.json').read_text())
            if type(extra['executions']) is not int or extra['executions']<0:raise ValueError('Invalid failed-execution count')
            if hashlib.sha256(Path(extra['evidence']).read_bytes()).hexdigest()!=extra['evidence_sha256']:raise ValueError('Failed-execution evidence changed')
            job['baseline_expected_executions']=expected_count+extra['executions']
            job['meter_anchor_unix']=int(min(previous)//60)*60
            job['driver_runtime_s']=7200
            job['measurement_use']='Native cumulative-meter deltas with count reconciliation and stable closure before each next cell'
            job['cells']=[{'query':q,'mode':m,'workers':w} for q in ('q6','q1','q12') for m,w in [('single',1)]+[('parallel',n) for n in (1,2,4,8,16,32)]]
    stage(cli,plan,folder,run_id,job,{'config.json':json.dumps(config,indent=2).encode(),'attachment.json':json.dumps(attach,indent=2).encode()})


def vm(cli,plan,folder,run_id,count,diagnostic=False,only=None):
    from evaluation.sql.parallel_azure_pool import validate_pool_count
    validate_pool_count(plan,count)
    nodes=json.loads((folder/('ready-nodes-'+str(count)+'.json')).read_text())
    source=(ROOT/'results/sql-parallel-aws-ec2-cluster/runs/scaling-01/settings.json' if count==8 else
            ROOT/'results/sql-parallel-aws-ec2-scale/runs/scaling-32-01/settings.json')
    aws=json.loads(source.read_text())
    if count==16:
        from sebs.experiments.sql_parallel import schedule
        options=dict(plan['settings'],workers=[1,2,4,8,16])
        aws['cases']=schedule(options)
    if diagnostic:aws['cases']=[c for c in aws['cases'] if c['repetition']==1]
    if only is not None:
        if not diagnostic:raise ValueError('Subsets are diagnostic-only')
        aws['cases']=[c for c in aws['cases'] if (c['query'],c['mode'],c['workers']) in only]
        if len(aws['cases'])!=len(only):raise ValueError('Unknown diagnostic subset')
    uploaded=json.loads((folder/'uploaded-objects.json').read_text())
    job={'mode':'vm','nodes':nodes,'cases':aws['cases'],'input':plan['input'],'expected':plan['expected'],
        'input_objects':[{k:v for k,v in row.items() if k not in ('account','container')} for row in uploaded['objects'] if row['account']==plan['data_account']],
        'stage_prefix':'azure-stage-'+plan['owner'][:12],'source_campaign_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),
        'blob_accounting':diagnostic,'measurement_use':'Blob diagnostic' if diagnostic else 'profile-off physical VM performance','native_plan':'sebs.experiments.sql_parallel.parallel_query'}
    stage(cli,plan,folder,run_id,job,{})


def collect(cli,plan,folder,run_id):
    owned(cli,plan);target=folder/'jobs'/run_id
    settings=json.loads((target/'settings.json').read_text());client=blobs(cli,plan)
    prefix=settings['report_prefix'];count=0
    index=target/'collection-etags.json';etags=json.loads(index.read_text()) if index.exists() else {}
    for blob in client.get_container_client('reports').list_blobs(name_starts_with=prefix):
        relative=Path(blob.name[len(prefix):])
        if relative.is_absolute() or '..' in relative.parts:raise ValueError('Unexpected report path')
        path=target/'collected'/relative;signature={'etag':str(blob.etag),'size':blob.size}
        if etags.get(str(relative))==signature and path.exists():continue
        path.parent.mkdir(parents=True,exist_ok=True)
        body=client.get_blob_client('reports',blob.name).download_blob().readall()
        if len(body)!=blob.size:raise ValueError('Report byte length changed during collection; recollect without submitting SQL')
        path.write_bytes(body);etags[str(relative)]=signature;save(index,etags);count+=1
    print('Collected files:',count,'; no query submitted')
    for name in ('driver-status.json','output/sql-parallel/status.json','status.json'):
        path=target/'collected'/name
        if path.exists():print(name,json.dumps(json.loads(path.read_text())))


def status(cli,plan,folder,run_id):
    owned(cli,plan)
    settings=json.loads((folder/'jobs'/run_id/'settings.json').read_text());client=blobs(cli,plan)
    from azure.core.exceptions import ResourceNotFoundError
    for name in ('driver-status.json','meter-windows.json'):
        try:body=client.get_blob_client('reports',settings['report_prefix']+name).download_blob().readall()
        except ResourceNotFoundError:continue
        value=json.loads(body);save(folder/'jobs'/run_id/'collected'/name,value)
        if name=='meter-windows.json':
            print('Billing cells closed:',sum(w.get('state')=='complete' for w in value),'/',len(settings.get('cells',[])))
            if value:print('Latest cell:',value[-1]['query'],value[-1]['mode'],value[-1]['workers'],value[-1]['state'])
        else:print(json.dumps(value))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('native','cohort','vm8','vm16','vm32','collect','status'))
    parser.add_argument('--run-id',required=True);parser.add_argument('--state-dir',type=Path,required=True)
    parser.add_argument('--credentials-file',type=Path,required=True);parser.add_argument('--diagnostic',action='store_true')
    parser.add_argument('--query');parser.add_argument('--mode',choices=('single','parallel'));parser.add_argument('--workers',type=int)
    args=parser.parse_args();credentials(args.credentials_file);plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:
        if args.command in ('native','cohort'):native(cli,plan,args.state_dir,args.run_id,args.diagnostic,args.query,args.mode,args.workers,args.command=='cohort')
        elif args.command in ('vm8','vm16','vm32'):vm(cli,plan,args.state_dir,args.run_id,int(args.command[2:]),args.diagnostic)
        elif args.command=='status':status(cli,plan,args.state_dir,args.run_id)
        else:collect(cli,plan,args.state_dir,args.run_id)


if __name__=='__main__':main()

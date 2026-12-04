"""Provision a bounded physical query-worker pool, reusing existing owned nodes."""
import argparse
from datetime import datetime,timedelta,timezone
import hashlib
import json
from pathlib import Path

from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import timestamp,scope
from evaluation.sql.parallel_azure_artifacts import build
from evaluation.sql.parallel_azure_bootstrap import bootstrap
from evaluation.sql.parallel_azure_templates import machines
from sebs.azure.control import AzureControl


def validate_pool_count(plan,count):
    if plan.get('billing_recovery'):raise ValueError('Billing recovery must not create query-worker VMs')
    if type(count) is not int or count not in (8,16,32):raise ValueError('Expected a supported physical-VM phase')
    maximum=plan.get('distributed_vm_max_workers',32)
    if type(maximum) is not int or maximum not in (16,32):raise ValueError('Invalid physical-VM capacity limit')
    if count>maximum:raise ValueError('Physical VM count exceeds the user-approved limit')

def launch(cli,plan,folder,count):
    validate_pool_count(plan,count)
    owned(cli,plan)
    driver=json.loads((folder/'driver-readiness.json').read_text())
    stdout='\n'.join(v.get('message','') for v in driver['response'].get('value',[]))
    if '"watchdog_active": true' not in stdout or 'DRIVER_DEPENDENCIES_READY' not in stdout:
        raise ValueError('Verify the active driver watchdog/dependencies before launching workers')
    safety=json.loads((folder/'safety-before-driver.json').read_text())
    if timestamp(safety['hard_stop_utc'])<=datetime.now(timezone.utc)+timedelta(minutes=30):
        raise ValueError('Insufficient remaining guarded runtime')
    launch_plan=dict(json.loads((folder/'launch-plan.json').read_text()),**plan)
    usage=cli.run(['vm','list-usage','--location',plan['region']])
    limits={r['name']['value'].lower():r for r in usage}
    vms=cli.run(['vm','list','--resource-group',plan['resource_group']])
    names={v['name']:v for v in vms}
    nodes=[{'name':'parallel-worker-'+str(i).zfill(2),'role':'worker','worker':i,'ip':'10.78.0.'+str(10+i),
        'size':plan['vm_sizes']['worker'],'profile_kind':'worker'} for i in range(1,count+1)]
    missing=[n for n in nodes if n['name'] not in names]
    for node in nodes:
        if node['name'] in names and names[node['name']].get('tags',{}).get('sebs.parallel.owner')!=plan['owner']:
            raise ValueError('Existing worker has a different owner')
    for key in ('cores','standarddsv5family'):
        row=limits[key]
        if int(row['currentValue'])+len(missing)*2>int(row['limit']):raise ValueError('Insufficient VM quota')
    node_path=folder/('nodes-'+str(count)+'.json')
    if not missing:save(node_path,nodes);print('Owned physical workers already exist:',count);return
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['data_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    connection='DefaultEndpointsProtocol=https;AccountName='+plan['data_account']+';AccountKey='+key+';EndpointSuffix=core.windows.net'
    private=folder/'private';token=json.loads((private/'access.json').read_text())['service_token']
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    blobs=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key)
    image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
    artifacts={}
    for node in missing:
        artifact=build(launch_plan,node,private,connection,token,image)
        blob=blobs.get_blob_client('artifacts',artifact['key'])
        with Path(artifact['path']).open('rb') as stream:blob.upload_blob(stream,overwrite=False,metadata={'sebs_sha256':artifact['sha256']})
        digest=hashlib.sha256()
        for chunk in blob.download_blob().chunks():digest.update(chunk)
        if digest.hexdigest()!=artifact['sha256']:raise ValueError('Remote worker bundle hash differs')
        artifacts[node['name']]=artifact
    shutdown=(datetime.now(timezone.utc)+timedelta(minutes=90)).strftime('%H%M')
    template=machines(launch_plan,missing,lambda p,n:bootstrap(p,n,artifacts[n['name']],safety),shutdown)
    name='parallel-workers-'+str(count).zfill(2)
    save(folder/(name+'-template.json'),template)
    save(node_path,nodes)
    deploy(cli,plan,folder,name,template)
    print('Physical query-worker VMs:',count,'; applications bootstrap separately; no SQL submitted')


def readiness(cli,plan,folder,count):
    owned(cli,plan)
    nodes=json.loads((folder/('nodes-'+str(count)+'.json')).read_text())
    request={'nodes':nodes,'account':plan['code_account'],'report':'readiness/nodes-'+str(count)+'.json'}
    script="python3 - <<'SEBS_WORKER_HEALTH'\nCONFIG="+repr(request)+'\n'+HEALTH+'\nSEBS_WORKER_HEALTH'
    response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',plan['driver_name'],
        '--command-id','RunShellScript','--scripts',script])
    save(folder/('readiness-control-'+str(count)+'.json'),response)
    for row in response.get('value',[]):print(row.get('message',''))
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    blobs=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key)
    report=json.loads(blobs.get_blob_client('reports',request['report']).download_blob().readall())
    save(folder/('worker-readiness-'+str(count)+'.json'),report)
    if report['ready']!=count:print('Applications still bootstrapping:',report['ready'],'/',count);return
    import tarfile
    for node in nodes:
        health=report['workers'][str(node['worker'])]['health']
        with tarfile.open(folder/'private'/(node['name']+'.tgz'),'r:gz') as archive:config=json.load(archive.extractfile('config.json'))
        expected={'worker':node['worker'],'package_sha256':plan['package_sha256'],'input_identity':plan['input_identity'],
            'active_container_cpus':2,'active_container_memory_mib':3008,'query_memory_mb':1536,
            'config_sha256':hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
            'runtime_sha256':hashlib.sha256(Path(__file__).with_name('parallel_azure_runtime.py').read_bytes()).hexdigest()}
        if any(health.get(k)!=v for k,v in expected.items()):raise ValueError('Worker package/configuration/allocation differs')
        node['instance_id']=scope(plan)+'/providers/Microsoft.Compute/virtualMachines/'+node['name']
        node['health']=expected
    save(folder/('ready-nodes-'+str(count)+'.json'),nodes)
    print('All physical worker packages and allocations verified:',count,'; no SQL submitted')


HEALTH=r"""
import json,urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode
root=Path('/opt/sebs-parallel')
token=next(line.split('=',1)[1] for line in (root/'private.env').read_text().splitlines() if line.startswith('SEBS_SERVICE_TOKEN='))
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def check(node):
    try:
        request=urllib.request.Request('http://'+node['ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(request,timeout=5) as response:health=json.load(response)
        return str(node['worker']),{'ready':health.get('status')=='ready','health':health}
    except Exception as error:return str(node['worker']),{'ready':False,'error_type':type(error).__name__}
with ThreadPoolExecutor(max_workers=8) as pool:workers=dict(pool.map(check,CONFIG['nodes']))
report={'ready':sum(row['ready'] for row in workers.values()),'total':len(workers),'workers':workers,'sql_queries_submitted':0}
query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
with opener.open(urllib.request.Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:bearer=json.load(response)['access_token']
body=json.dumps(report,indent=2).encode()
request=urllib.request.Request('https://'+CONFIG['account']+'.blob.core.windows.net/reports/'+CONFIG['report'],data=body,method='PUT',
    headers={'Authorization':'Bearer '+bearer,'x-ms-version':'2021-12-02','x-ms-blob-type':'BlockBlob','Content-Type':'application/json'})
with opener.open(request,timeout=30) as response:assert response.status==201
print(json.dumps({k:v for k,v in report.items() if k!='workers'}))
"""


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check',action='store_true')
    parser.add_argument('--count',type=int,required=True);parser.add_argument('--state-dir',type=Path,required=True)
    parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:(readiness if args.check else launch)(cli,plan,args.state_dir,args.count)


if __name__=='__main__':main()

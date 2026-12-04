"""Apply a verified runtime-only package revision before benchmark queries."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
import argparse
import hashlib
import json
import os
from pathlib import Path

from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_artifacts import build
from sebs.azure.control import AzureControl

REFRESH=r'''
import hashlib,io,json,subprocess,tarfile,time
from pathlib import Path
from urllib.request import Request,build_opener,ProxyHandler
from urllib.parse import urlencode
root=Path('/opt/sebs-parallel');old=json.loads((root/'config.json').read_text())
if old['package_sha256'] not in (CONFIG['previous'],CONFIG['package_sha256']):raise ValueError('Unexpected existing package')
if (root/'jobs/active.json').exists():raise ValueError('Refuse dependency changes after measured jobs were launched')
opener=build_opener(ProxyHandler({}));query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
with opener.open(Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:token=json.load(response)['access_token']
with opener.open(Request('https://'+CONFIG['account']+'.blob.core.windows.net/artifacts/'+CONFIG['key'],headers={'Authorization':'Bearer '+token,'x-ms-version':'2021-12-02'}),timeout=60) as response:payload=response.read()
if hashlib.sha256(payload).hexdigest()!=CONFIG['sha256']:raise ValueError('Runtime bundle hash differs')
state=subprocess.run(['docker','inspect','sebs-parallel'],capture_output=True,text=True)
if state.returncode==0:
    current=json.loads(state.stdout)[0]
    if current['Config']['Image']!=CONFIG['image'] or 'parallel_azure_runtime.py' not in ' '.join(current['Config']['Cmd']):raise ValueError('Unexpected container')
    subprocess.run(['docker','rm','-f','sebs-parallel'],check=True)
(root/'package-revision-before-six.json').write_text(json.dumps({'package_sha256':old['package_sha256'],'benchmark_queries_before_revision':0}))
with tarfile.open(fileobj=io.BytesIO(payload),mode='r:gz') as archive:
    if any(Path(m.name).is_absolute() or '..' in Path(m.name).parts or m.issym() or m.islnk() for m in archive.getmembers()):raise ValueError('Unsafe runtime bundle')
    archive.extractall(root,filter='data')
(root/'private.env').chmod(0o600)
subprocess.run(['/usr/bin/python3',str(root/'install.py')],check=True)
print(json.dumps({'state':'runtime_refreshed','package_sha256':CONFIG['package_sha256'],'sql_queries':0}))
'''


def refresh(cli,plan,folder,count):
    owned(cli,plan)
    build_status=json.loads((folder/'build-six/status.json').read_text())
    if build_status['state']!='passed' or build_status['sha256']!=plan['package_sha256']:raise ValueError('Isolated service validation required')
    launch=json.loads((folder/'launch-plan.json').read_text());launch.update(plan);save(folder/'launch-plan.json',launch)
    nodes=json.loads((folder/('nodes-'+str(count)+'.json')).read_text())
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['data_account']])
    secret=keys[0]['value'];cli.secrets.append(secret)
    connection='DefaultEndpointsProtocol=https;AccountName='+plan['data_account']+';AccountKey='+secret+';EndpointSuffix=core.windows.net'
    private=folder/'private';token=json.loads((private/'access.json').read_text())['service_token'];cli.secrets.append(token)
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    blobs=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key)
    image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
    artifacts={}
    history=private/'revisions/before-six';history.mkdir(parents=True,exist_ok=True);os.chmod(history,0o700)
    for node in nodes:
        original=private/(node['name']+'.tgz')
        if original.exists():
            if (history/original.name).exists():raise ValueError('Worker refresh already staged; inspect before resubmitting')
            original.rename(history/original.name)
        artifact=build(launch,node,private,connection,token,image);artifacts[node['name']]=artifact
        blob=blobs.get_blob_client('artifacts',artifact['key'])
        with Path(artifact['path']).open('rb') as stream:blob.upload_blob(stream,overwrite=False,metadata={'sebs_sha256':artifact['sha256']})
    def apply(node):
        artifact=artifacts[node['name']]
        request={'account':plan['code_account'],'key':artifact['key'],'sha256':artifact['sha256'],
            'package_sha256':plan['package_sha256'],'previous':plan['dependency_repair']['previous_package_sha256'],'image':image}
        script="python3 - <<'SEBS_RUNTIME_REFRESH'\nCONFIG="+repr(request)+'\n'+REFRESH+'\nSEBS_RUNTIME_REFRESH'
        response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',node['name'],
            '--command-id','RunShellScript','--scripts',script])
        safe=json.loads(cli.redact(json.dumps(response)))
        save(folder/'runtime-refresh-six'/(node['name']+'.json'),safe)
        output='\n'.join(row.get('message','') for row in safe.get('value',[]))
        success='runtime_refreshed' in output
        print(node['name'],'runtime revision dispatched:',success,flush=True)
        return {'worker':node['worker'],'refreshed':success}
    with ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(apply,nodes))
    save(folder/'runtime-refresh-six/summary.json',{'results':results,'checked_at':datetime.now(timezone.utc).isoformat(),'sql_queries':0})


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--count',type=int,default=8)
    parser.add_argument('--state-dir',type=Path,required=True);parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file);plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:refresh(cli,plan,args.state_dir,args.count)


if __name__=='__main__':main()

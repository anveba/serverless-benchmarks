"""Receipt-backed setup for the owned Azure SQL study. Never submits SQL."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import stat
from zipfile import ZipFile

from sebs.azure.control import AzureControl
from sebs.storage.azure_postgresql import can_assign_roles
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import scope,timestamp
from evaluation.sql.parallel_azure_templates import foundation,function


def credentials(path):
    path=Path(path)
    if path.is_symlink():raise ValueError('Credential file must not be a symlink')
    st=path.stat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid!=os.getuid() or stat.S_IMODE(st.st_mode)!=0o600:
        raise ValueError('Expected a private credential file owned by the current user')
    value=json.loads(path.read_text())
    keys=('AZURE_SECRET_APPLICATION_ID','AZURE_SECRET_TENANT','AZURE_SECRET_PASSWORD')
    if any(not isinstance(value.get(k),str) or not value[k] for k in keys):raise ValueError('Missing Azure credentials')
    for k in keys:os.environ[k]=value[k]


def owned(cli,plan):
    group=cli.run(['group','show','--name',plan['resource_group']])
    if group['id'].lower()!=scope(plan).lower() or group.get('tags',{}).get('sebs.parallel.owner')!=plan['owner']:
        raise ValueError('Live resource-group owner differs')
    if datetime.now(timezone.utc)>=timestamp(plan['stop_before_utc']):raise ValueError('Study stop date has passed')
    return group


def deploy(cli,plan,folder,name,template):
    receipt=folder/'deployments'/(name+'.json')
    old=json.loads(receipt.read_text()) if receipt.exists() else None
    body_sha=hashlib.sha256(json.dumps(template,sort_keys=True).encode()).hexdigest()
    deployments=cli.run(['deployment','group','list','--resource-group',plan['resource_group']])
    live=next((d for d in deployments if d['name']==name),None)
    if live is not None:
        state=live['properties']['provisioningState']
        if old is None or old['template_sha256']!=body_sha:
            raise ValueError('Existing deployment has no matching local receipt')
        if state=='Succeeded':
            save(receipt,dict(old,state=state));print(name+': already succeeded');return live
        raise RuntimeError('Recorded deployment is '+state+'; inspect it before any resubmission')
    if old is not None:raise RuntimeError('Submission already recorded; remote state is ambiguous; do not resubmit')
    save(receipt,{'name':name,'template_sha256':body_sha,'state':'submitting','recorded_at':datetime.now(timezone.utc).isoformat()})
    result=cli.deploy(plan['resource_group'],name,template)
    save(receipt,{'name':name,'template_sha256':body_sha,'state':result['properties']['provisioningState'],
                  'id':result['id'],'recorded_at':datetime.now(timezone.utc).isoformat()})
    print(name+': '+result['properties']['provisioningState'])
    return result


def stage_foundation(cli,plan,folder):
    owned(cli,plan)
    if not can_assign_roles(cli,scope(plan)):raise ValueError('Owned-group role assignment permission missing')
    # This stage creates no VM, public IP or Function App. Its only storage is
    # the frozen ~3-GB input and artifacts; compute leases start at VM launch.
    deploy(cli,plan,folder,'parallel-foundation',foundation(plan))
    save(folder/'foundation.json',{'state':'ready','resource_group':plan['resource_group'],
        'created_at':datetime.now(timezone.utc).isoformat(),'vms_created':0,'function_apps_created':0,'sql_queries':0,
        'scope':'Private storage and private virtual network only; no compute launched'})


def stage_function(cli,plan,folder):
    owned(cli,plan)
    for namespace in ('Microsoft.App','Microsoft.Web'):
        provider=cli.run(['provider','show','--namespace',namespace])
        if provider['registrationState']!='Registered':
            cli.run(['provider','register','--namespace',namespace,'--wait'],json_output=False)
    # Closed ingress until a verified private coordinator is available.
    deploy(cli,plan,folder,'parallel-functions-v2',function(plan))
    app=cli.run(['rest','--method','get','--uri',scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']+'?api-version=2024-04-01'])
    prop=app['properties']
    save(folder/'function-hosting.json',{'id':app['id'],'state':prop.get('state'),
        'defaultHostName':prop.get('defaultHostName'),'functionAppConfig':prop.get('functionAppConfig'),
        'checked_at':datetime.now(timezone.utc).isoformat(),'benchmark_invocations':0})
    print('Functions hosting recorded; ingress closed, no always-ready instances or benchmark invocations.')


def upload(cli,plan,folder):
    owned(cli,plan)
    from azure.storage.blob import BlobServiceClient
    from azure.core.exceptions import ResourceNotFoundError
    work=[]
    for item in plan['input_objects']:
        work.append((plan['data_account'],plan['input']['bucket']['bucket'],item['key'],Path(item['local_path']),item['sha256']))
    work.append((plan['code_account'],'artifacts',plan['code_key'],Path(plan['archive']),plan['package_sha256']))
    for _,_,_,path,sha in work:
        if hashlib.sha256(path.read_bytes()).hexdigest()!=sha:raise ValueError('Frozen local artifact changed')
    clients={}
    for account in (plan['data_account'],plan['code_account']):
        keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',account])
        key=keys[0]['value'];cli.secrets.append(key)
        clients[account]=BlobServiceClient('https://'+account+'.blob.core.windows.net',credential=key)
    rows=[]
    for index,(account,container,name,path,sha) in enumerate(work):
        blob=clients[account].get_blob_client(container,name)
        try:head=blob.get_blob_properties()
        except ResourceNotFoundError:head=None
        if head is not None and (head.size!=path.stat().st_size or head.metadata.get('sebs_sha256')!=sha):
            raise ValueError('Remote frozen object differs; refusing overwrite')
        if head is None:
            with path.open('rb') as stream:
                blob.upload_blob(stream,length=path.stat().st_size,overwrite=False,metadata={'sebs_sha256':sha},max_concurrency=4)
            head=blob.get_blob_properties()
        digest=hashlib.sha256()
        for chunk in blob.download_blob(max_concurrency=4).chunks():digest.update(chunk)
        if digest.hexdigest()!=sha:raise ValueError('Remote object hash differs')
        rows.append({'account':account,'container':container,'key':name,'bytes':head.size,'sha256':sha,'etag':str(head.etag)})
        save(folder/'uploaded-objects.json',{'state':'complete' if len(rows)==len(work) else 'uploading','objects':rows,
            'checked_at':datetime.now(timezone.utc).isoformat(),'sql_queries':0})
        print('Verified remote object '+str(index+1)+'/'+str(len(work)),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('foundation','upload','function','quota','status'))
    parser.add_argument('--state-dir',type=Path,required=True)
    parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:
        owned(cli,plan)
        if args.command=='foundation':stage_foundation(cli,plan,args.state_dir)
        elif args.command=='upload':upload(cli,plan,args.state_dir)
        elif args.command=='function':stage_function(cli,plan,args.state_dir)
        elif args.command=='quota':
            app=scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']
            detectors=cli.run(['rest','--method','get','--uri',app+'/detectors?api-version=2024-04-01'])
            names=[d['name'] for d in detectors.get('value',[])]
            matches=[name for name in names if 'flex' in name.lower() and 'quota' in name.lower()]
            save(args.state_dir/'quota-detectors.json',{'names':names,'matching':matches,'checked_at':datetime.now(timezone.utc).isoformat()})
            print('Flex quota detectors:',matches)
            for name in matches:
                data=cli.run(['rest','--method','get','--uri',app+'/detectors/'+name+'?api-version=2024-04-01'])
                save(args.state_dir/('quota-'+name+'.json'),data)
                print('Saved quota evidence for',name)
        else:
            resources=cli.run(['resource','list','--resource-group',plan['resource_group']])
            print(json.dumps([{'name':r['name'],'type':r['type']} for r in resources],indent=2))


if __name__=='__main__':main()

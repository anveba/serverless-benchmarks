"""Launch the single Azure coordinator with an early owned-group watchdog."""
import argparse
from datetime import datetime,timedelta,timezone
import hashlib
import json
import os
from pathlib import Path
import secrets

from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import prepare,scope
from evaluation.sql.parallel_azure_artifacts import build
from evaluation.sql.parallel_azure_bootstrap import bootstrap
from evaluation.sql.parallel_azure_templates import machines
from sebs.azure.control import AzureControl


def launch(cli,plan,folder):
    owned(cli,plan)
    if (folder/'driver-launch.json').exists():raise ValueError('Driver launch already recorded; use status')
    uploaded=json.loads((folder/'uploaded-objects.json').read_text())
    if uploaded['state']!='complete' or len(uploaded['objects'])!=47:raise ValueError('Complete and verify frozen uploads first')
    safety=prepare(plan)
    image=cli.run(['vm','image','show','--urn',plan['image'],'--location',plan['region']])
    if image.get('hyperVGeneration')!='V2' or image.get('plan'):raise ValueError('Expected a Gen2 Ubuntu image without purchase terms')
    exact=':'.join(plan['image'].split(':')[:3]+[image['name']])
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.hazmat.primitives.serialization import Encoding,PublicFormat
    public=rsa.generate_private_key(public_exponent=65537,key_size=2048).public_key().public_bytes(Encoding.OpenSSH,PublicFormat.OpenSSH).decode()
    launch_plan=dict(plan,resolved_image=exact,ssh_public_key=public)
    save(folder/'launch-plan.json',launch_plan);save(folder/'safety-before-driver.json',safety)
    provider=cli.run(['provider','show','--namespace','Microsoft.DevTestLab'])
    if provider['registrationState']!='Registered':cli.run(['provider','register','--namespace','Microsoft.DevTestLab','--wait'],json_output=False)
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['data_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    connection='DefaultEndpointsProtocol=https;AccountName='+plan['data_account']+';AccountKey='+key+';EndpointSuffix=core.windows.net'
    private=folder/'private';private.mkdir(exist_ok=True);os.chmod(private,0o700)
    access=private/'access.json'
    if access.exists():token=json.loads(access.read_text())['service_token']
    else:
        token=secrets.token_urlsafe(40)
        fd=os.open(access,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,'w') as stream:json.dump({'service_token':token},stream)
    node={'name':plan['driver_name'],'role':'driver','worker':0,'ip':plan['driver_ip'],
          'size':plan['vm_sizes']['worker'],'profile_kind':'worker'}
    docker=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
    artifact=build(launch_plan,node,private,connection,token,docker)
    from azure.storage.blob import BlobServiceClient
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key).get_blob_client('artifacts',artifact['key'])
    with Path(artifact['path']).open('rb') as stream:blob.upload_blob(stream,overwrite=False,metadata={'sebs_sha256':artifact['sha256']})
    remote=hashlib.sha256()
    for chunk in blob.download_blob().chunks():remote.update(chunk)
    if remote.hexdigest()!=artifact['sha256']:raise ValueError('Remote bootstrap bundle hash differs')
    shutdown=(datetime.now(timezone.utc)+timedelta(minutes=90)).strftime('%H%M')
    template=machines(launch_plan,[node],lambda p,n:bootstrap(p,n,artifact,safety),shutdown)
    save(folder/'driver-template.json',template)
    save(folder/'driver-launch.json',{'state':'submitting','node':node,'safety':safety,'artifact_sha256':artifact['sha256'],
        'image':exact,'docker_image':docker,'compute_price_usd_per_hour':plan['prices']['USD']['vm_hourly']['Standard_D2s_v5'],
        'recorded_at':datetime.now(timezone.utc).isoformat(),'sql_queries':0})
    result=deploy(cli,plan,folder,'parallel-driver-01',template)
    receipt=json.loads((folder/'driver-launch.json').read_text());receipt['state']=result['properties']['provisioningState']
    save(folder/'driver-launch.json',receipt)
    print('Single driver requested; no query-worker VM pool or SQL submitted. Use driver status for bootstrap.')


def status(cli,plan,folder):
    owned(cli,plan)
    resource=scope(plan)+'/providers/Microsoft.Compute/virtualMachines/'+plan['driver_name']
    live=cli.run(['rest','--method','get','--uri',resource+'/instanceView?api-version=2024-03-01'],missing_ok=True)
    if live is None:print('Driver VM absent');return
    print('Driver:',[s['code'] for s in live.get('statuses',[])])
    script="""python3 - <<'SEBS_READINESS'
import json,subprocess
from pathlib import Path
root=Path('/opt/sebs-parallel')
p=root/'install-result.json'
print(json.dumps({'install':json.loads(p.read_text()) if p.exists() else 'pending','watchdog_active':subprocess.run(['systemctl','is-active','--quiet','sebs-study-watchdog.service']).returncode==0,'cloud_init_done':Path('/var/lib/cloud/instance/boot-finished').exists()}))
SEBS_READINESS"""
    response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',plan['driver_name'],
        '--command-id','RunShellScript','--scripts',script])
    save(folder/'driver-readiness.json',{'checked_at':datetime.now(timezone.utc).isoformat(),'response':response})
    for row in response.get('value',[]):print(row.get('message',''))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('launch','status'))
    parser.add_argument('--state-dir',type=Path,required=True)
    parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:
        (launch if args.command=='launch' else status)(cli,plan,args.state_dir)


if __name__=='__main__':main()

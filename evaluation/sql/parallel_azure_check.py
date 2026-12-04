"""Check the native SeBS attachment on the existing cloud driver, without queries."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import tarfile

from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_publish import attachment
from sebs.azure.control import AzureControl


def check(cli,plan,folder):
    owned(cli,plan)
    config=json.loads((Path(__file__).resolve().parents[2]/'configs/sql-parallel-azure.example.json').read_text())
    config['deployment']['azure']['credentials']['subscription_id']=plan['subscription']
    config['experiments']['sql-parallel']['workers']=[1]
    attach=attachment(plan,folder,1)
    save(folder/'attachment-check-config.json',config);save(folder/'attachment-check.json',attach)
    buffer=io.BytesIO()
    with tarfile.open(fileobj=buffer,mode='w:gz') as archive:
        for name,value in [('config.json',config),('attachment.json',attach)]:
            data=json.dumps(value,indent=2).encode();entry=tarfile.TarInfo(name);entry.size=len(data);entry.mode=0o600
            archive.addfile(entry,io.BytesIO(data))
    payload=buffer.getvalue();sha=hashlib.sha256(payload).hexdigest();key='checks/attachment-'+sha+'.tgz'
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    secret=keys[0]['value'];cli.secrets.append(secret)
    blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=secret).get_blob_client('artifacts',key)
    blob.upload_blob(payload,overwrite=True,metadata={'sebs_sha256':sha})
    image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
    args={'account':plan['code_account'],'key':key,'sha256':sha,'image':image}
    script="""python3 - <<'SEBS_NATIVE_CHECK'
CONFIG="""+repr(args)+"""
import hashlib,json,subprocess,tarfile,io
from pathlib import Path
from urllib.request import Request,build_opener,ProxyHandler
from urllib.parse import urlencode
root=Path('/opt/sebs-parallel');check=root/'check';check.mkdir(exist_ok=True)
opener=build_opener(ProxyHandler({}))
query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
with opener.open(Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:token=json.load(response)['access_token']
with opener.open(Request('https://'+CONFIG['account']+'.blob.core.windows.net/artifacts/'+CONFIG['key'],headers={'Authorization':'Bearer '+token,'x-ms-version':'2021-12-02'}),timeout=60) as response:data=response.read()
if hashlib.sha256(data).hexdigest()!=CONFIG['sha256']:raise ValueError('Attachment artifact changed')
with tarfile.open(fileobj=io.BytesIO(data),mode='r:gz') as archive:
    if {m.name for m in archive.getmembers()}!={'config.json','attachment.json'}:raise ValueError('Unexpected attachment bundle')
    archive.extractall(check,filter='data')
args=['docker','run','--rm','--network','host','--env-file',str(root/'private.env'),'-e','PYTHONPATH=/study/coordinator-extra:/study/coordinator-site:/study/repo',
    '-v',str(root)+':/study',CONFIG['image'],'python','-m','sebs.cli','experiment','invoke','sql-parallel','--config','/study/check/config.json',
    '--attachment','/study/check/attachment.json','--attachment-check-only','--output-dir','/study/check/output']
result=subprocess.run(args,text=True,capture_output=True,timeout=240)
(check/'native-check.log').write_text(result.stdout+'\\n'+result.stderr)
lines=[json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
if result.returncode or not lines:
    print(json.dumps({'state':'failed','returncode':result.returncode,'log':'/opt/sebs-parallel/check/native-check.log','benchmark_queries_submitted':0}))
    print(result.stderr[-3500:])
    raise SystemExit(1)
report=lines[-1]
if report.get('status')!='ATTACHMENT_READY' or report.get('benchmark_queries_submitted')!=0:raise ValueError('Native attachment check differs')
(check/'result.json').write_text(json.dumps(report,indent=2))
print(json.dumps(report))
SEBS_NATIVE_CHECK"""
    response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',plan['driver_name'],
        '--command-id','RunShellScript','--scripts',script])
    save(folder/'native-attachment-check.json',response)
    for row in response.get('value',[]):print(row.get('message',''))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,required=True);parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:check(cli,plan,args.state_dir)


if __name__=='__main__':main()

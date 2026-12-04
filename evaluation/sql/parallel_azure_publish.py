"""Publish the frozen SeBS ZIP; no Function or SQL invocation."""
import argparse
from datetime import datetime,timedelta,timezone
import hashlib
import json
from pathlib import Path
import time

from azure.storage.blob import generate_blob_sas,BlobSasPermissions
from sebs.azure.control import AzureControl
from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import scope
from evaluation.sql.parallel_azure_templates import document


def publish(cli,plan,folder):
    owned(cli,plan)
    receipt=folder/'publication.json'
    name='publish-'+plan['package_sha256'][:12]
    if receipt.exists():
        old=json.loads(receipt.read_text())
        if old['package_sha256']!=plan['package_sha256']:raise ValueError('Publication package changed')
        live=cli.run(['deployment','group','show','--resource-group',plan['resource_group'],'--name',name])
        if live['properties']['provisioningState']!='Succeeded':raise ValueError('Publication incomplete; inspect without resubmitting')
        print('Recorded publication succeeded; no resubmission.')
        return old
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    sas=generate_blob_sas(account_name=plan['code_account'],container_name='artifacts',blob_name=plan['code_key'],
        account_key=key,permission=BlobSasPermissions(read=True),expiry=datetime.now(timezone.utc)+timedelta(hours=1),protocol='https')
    url='https://'+plan['code_account']+'.blob.core.windows.net/artifacts/'+plan['code_key']+'?'+sas
    cli.secrets.extend([sas,url])
    template=document([{'type':'Microsoft.Web/sites/extensions','apiVersion':'2022-09-01',
        'name':plan['function_name']+'/onedeploy','properties':{'packageUri':url,'remoteBuild':False}}])
    result=deploy(cli,plan,folder,name,template)
    metadata={'id':result['id'],'package_sha256':plan['package_sha256'],'state':result['properties']['provisioningState'],
        'recorded_at':datetime.now(timezone.utc).isoformat(),'function_invocations':0,'sql_queries':0}
    save(receipt,metadata)
    app=scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']
    deadline=time.monotonic()+180
    while True:
        functions=cli.run(['rest','--method','get','--uri',app+'/functions?api-version=2024-04-01'])
        names=[f['name'].split('/')[-1] for f in functions.get('value',[])]
        if 'handler' in names:
            metadata['handler_indexed']=True;save(receipt,metadata);print('Frozen native handler published and indexed; no invocation.');return metadata
        if time.monotonic()>deadline:raise TimeoutError('Publication succeeded, handler indexing pending; inspect without resubmitting')
        time.sleep(5)


def attachment(plan,folder,concurrency_budget):
    if type(concurrency_budget) is not int or not 1<=concurrency_budget<=32:raise ValueError('Invalid confirmed concurrency')
    publication=json.loads((folder/'publication.json').read_text())
    if publication.get('state')!='Succeeded' or not publication.get('handler_indexed'):raise ValueError('Handler not indexed')
    uploaded=json.loads((folder/'uploaded-objects.json').read_text())
    if uploaded['state']!='complete':raise ValueError('Frozen uploads incomplete')
    app=scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']
    inputs=plan['input']
    return {'schema_version':2,'provider':'azure','subscription':plan['subscription'],'region':plan['region'],'owner':plan['owner'],
        'deployment':{'name':'azure','region':plan['region'],'credentials':{'subscription_id':plan['subscription']}},
        'data_account':plan['data_account'],'code_account':plan['code_account'],'code_key':plan['code_key'],'code_sha256':plan['package_sha256'],
        'app_id':app,'publication_id':publication['id'],'endpoint':'https://'+plan['function_name']+'.azurewebsites.net/api/handler',
        'function_name':plan['function_name'],'concurrency_budget':concurrency_budget,'input':inputs,
        'input_identity':hashlib.sha256(json.dumps(inputs,sort_keys=True).encode()).hexdigest(),
        'input_objects':[{k:v for k,v in row.items() if k not in ('account','container')} for row in uploaded['objects'] if row['account']==plan['data_account']],
        'expected':plan['expected'],'function_config':{'architecture':'x64','memory':4096,'runtime':{'language':'python','version':'3.12'},'timeout':300}}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,required=True);parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:publish(cli,plan,args.state_dir)


if __name__=='__main__':main()

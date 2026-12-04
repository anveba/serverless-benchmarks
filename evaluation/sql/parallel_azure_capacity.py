"""Temporary, separate non-SQL app for observing usable Flex concurrency."""
import argparse
from datetime import datetime,timedelta,timezone
import hashlib
import io
import ipaddress
import json
from pathlib import Path
from zipfile import ZipFile,ZipInfo

from azure.storage.blob import BlobServiceClient,generate_blob_sas,BlobSasPermissions
from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_templates import function,document
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import scope,timestamp
from sebs.azure.control import AzureControl

HANDLER='''import json,os,socket,time,uuid
import azure.functions as func
BOOT=uuid.uuid4().hex
def main(req:func.HttpRequest,context:func.Context)->func.HttpResponse:
    begin=time.time()
    time.sleep(30)
    return func.HttpResponse(json.dumps({'instance':os.environ.get('WEBSITE_INSTANCE_ID') or socket.gethostname(),'boot':BOOT,
        'begin':begin,'end':time.time(),'invocation_id':context.invocation_id,'sql_queries':0}),mimetype='application/json')
'''


def entry(name,date=(1980,1,1,0,0,0)):
    info=ZipInfo(name,date);info.external_attr=0o100644<<16;return info

def package():
    buffer=io.BytesIO()
    with ZipFile(buffer,'w') as archive:
        archive.writestr(entry('host.json',(1980,1,1,0,0,0)),json.dumps({'version':'2.0','functionTimeout':'00:01:00','extensionBundle':{'id':'Microsoft.Azure.Functions.ExtensionBundle','version':'[4.0.0, 5.0.0)'}}))
        archive.writestr(entry('handler/__init__.py',(1980,1,1,0,0,0)),'')
        archive.writestr(entry('handler/handler.py',(1980,1,1,0,0,0)),HANDLER)
        archive.writestr(entry('handler/function.json',(1980,1,1,0,0,0)),json.dumps({'scriptFile':'handler.py','bindings':[
            {'authLevel':'anonymous','type':'httpTrigger','direction':'in','name':'req','methods':['post']},
            {'type':'http','direction':'out','name':'$return'}]}))
    return buffer.getvalue()


def prepare(cli,plan,folder):
    owned(cli,plan)
    if timestamp(json.loads((folder/'safety-before-driver.json').read_text())['hard_stop_utc'])<=datetime.now(timezone.utc)+timedelta(minutes=15):
        raise ValueError('Insufficient guarded runtime')
    main=cli.run(['rest','--method','get','--uri',scope(plan)+'/providers/Microsoft.Web/sites/'+plan['function_name']+'/config/web?api-version=2024-04-01'])
    ingress=main['properties']
    if ingress.get('ipSecurityRestrictionsDefaultAction')!='Deny' or any(r.get('action','Allow')=='Allow' for r in (ingress.get('ipSecurityRestrictions') or [])):
        raise ValueError('Main benchmark ingress must remain closed during the separate capacity phase')
    save(folder/'capacity-safety.json',{'main_ingress_denied':True,'temporary_auxiliary_apps':1,'total_apps_during_probe':2,'maximum_busy_apps':1,'maximum_concurrent_invocations':32,'must_remove_auxiliary_before_benchmark':True})
    public=cli.run(['network','public-ip','show','--resource-group',plan['resource_group'],'--name',plan['driver_name']+'-ip'])['ipAddress']
    ipaddress.IPv4Address(public)
    auxiliary=dict(plan,function_name='sebs-capacity-'+plan['owner'][:12],function_plan='capacity-flex')
    template=function(auxiliary,public)
    for resource in template['resources']:
        if resource['type']=='Microsoft.Web/sites':
            settings=resource['properties']['siteConfig']['appSettings']
            resource['properties']['siteConfig']['appSettings']=[s for s in settings if s['name'] not in ('STORAGE_CONNECTION_STRING','SEBS_PARALLEL')]
    deploy(cli,plan,folder,'parallel-capacity-host',template)
    payload=package();sha=hashlib.sha256(payload).hexdigest();key='capacity/'+sha+'.zip'
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    secret=keys[0]['value'];cli.secrets.append(secret)
    blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=secret).get_blob_client('artifacts',key)
    blob.upload_blob(payload,overwrite=False,metadata={'sebs_sha256':sha})
    sas=generate_blob_sas(account_name=plan['code_account'],container_name='artifacts',blob_name=key,account_key=secret,
        permission=BlobSasPermissions(read=True),expiry=datetime.now(timezone.utc)+timedelta(hours=1),protocol='https')
    url='https://'+plan['code_account']+'.blob.core.windows.net/artifacts/'+key+'?'+sas
    cli.secrets.extend([sas,url])
    deployment=document([{'type':'Microsoft.Web/sites/extensions','apiVersion':'2022-09-01','name':auxiliary['function_name']+'/onedeploy',
        'properties':{'packageUri':url,'remoteBuild':False}}])
    published=deploy(cli,plan,folder,'capacity-publish-'+sha[:12],deployment)
    info={'app_name':auxiliary['function_name'],'plan_name':auxiliary['function_plan'],
        'endpoint':'https://'+auxiliary['function_name']+'.azurewebsites.net/api/handler','code_sha256':sha,
        'publication_id':published['id'],'hold_seconds':30,'requests':32,'maximum_instance_count':32,'memory_mb':4096,
        'scope':'Temporary non-SQL capacity app; benchmark app and its package/caches untouched','benchmark_queries':0,
        'expected_hold_compute_usd':32*4*30*plan['prices']['USD']['records']['function_compute']['retailPrice']}
    save(folder/'capacity-app.json',info);print('Separate capacity app prepared; no SQL or requests submitted yet.')


PROBE=r'''
import json,time,urllib.request,urllib.error
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode
root=Path('/opt/sebs-parallel/capacity')/CONFIG['attempt'];root.mkdir(parents=True,exist_ok=True)
receipt=root/'submission.json'
if receipt.exists():raise ValueError('Capacity submission already recorded; do not resubmit')
receipt.write_text(json.dumps({'state':'submitted','requests':32,'sql_queries':0,'started_at':time.time()}))
report={'state':'running','sql_queries':0,'benchmark_queries':0,'rows':[],'scope':'Capacity-only, not latency observations'}
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def request(index):
    begin=time.time()
    try:
        request=urllib.request.Request(CONFIG['endpoint'],data=b'{}',headers={'Content-Type':'application/json'})
        with opener.open(request,timeout=180) as response:body=json.load(response)
        if body.get('sql_queries')!=0 or not body.get('instance') or body['end']-body['begin']<29:raise ValueError('Invalid capacity response')
        return {'index':index,'valid':True,'client_begin':begin,'client_end':time.time(),'response':body}
    except Exception as error:return {'index':index,'valid':False,'client_begin':begin,'client_end':time.time(),'error_type':type(error).__name__,'http_status':getattr(error,'code',None)}
with ThreadPoolExecutor(max_workers=32) as pool:report['rows']=list(pool.map(request,range(32)))
valid=[r['response'] for r in report['rows'] if r['valid']]
events=sorted([(r['begin'],1) for r in valid]+[(r['end'],-1) for r in valid])
active=maximum=0
for _,delta in events:active+=delta;maximum=max(maximum,active)
report.update(state='complete',valid=len(valid),unique_instances=len({r['instance'] for r in valid}),
    maximum_overlapping_handlers=maximum,capacity_32_observed=len(valid)==32 and maximum==32,
    quota_value_unknown=True,finished_at=time.time(),automatic_retries=False)
(root/'report.json').write_text(json.dumps(report,indent=2))
query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
with opener.open(urllib.request.Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:token=json.load(response)['access_token']
body=json.dumps(report,indent=2).encode()
request=urllib.request.Request('https://'+CONFIG['account']+'.blob.core.windows.net/reports/capacity-'+CONFIG['attempt']+'/report.json',data=body,method='PUT',
    headers={'Authorization':'Bearer '+token,'x-ms-version':'2021-12-02','x-ms-blob-type':'BlockBlob','Content-Type':'application/json'})
with opener.open(request,timeout=30) as response:assert response.status==201
print(json.dumps({k:v for k,v in report.items() if k!='rows'}))
'''


def run(cli,plan,folder,attempt="02"):
    owned(cli,plan)
    if not __import__('re').fullmatch('[0-9]{2}',attempt):raise ValueError('Invalid probe attempt')
    if (folder/('capacity-submission-'+attempt+'.json')).exists():raise ValueError('Capacity run already recorded; inspect instead of resubmitting')
    app=json.loads((folder/'capacity-app.json').read_text())
    appid=scope(plan)+'/providers/Microsoft.Web/sites/'+app['app_name']
    # The indexed-functions ARM endpoint can fail independently of the HTTP
    # endpoint when access restrictions apply. Probe the bounded HTTP handler
    # directly; preserve every response and never infer capacity from metadata.
    script="python3 - <<'SEBS_CAPACITY'\nCONFIG="+repr({'endpoint':app['endpoint'],'account':plan['code_account'],'attempt':attempt})+'\n'+PROBE+'\nSEBS_CAPACITY'
    save(folder/('capacity-submission-'+attempt+'.json'),{'state':'submitting','recorded_at':datetime.now(timezone.utc).isoformat(),'requests':32,'benchmark_queries':0})
    response=cli.run(['vm','run-command','invoke','--resource-group',plan['resource_group'],'--name',plan['driver_name'],
        '--command-id','RunShellScript','--scripts',script])
    save(folder/('capacity-control-response-'+attempt+'.json'),response)
    for row in response.get('value',[]):print(row.get('message',''))
    keys=cli.run(['storage','account','keys','list','--resource-group',plan['resource_group'],'--account-name',plan['code_account']])
    key=keys[0]['value'];cli.secrets.append(key)
    blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key).get_blob_client('reports','capacity-'+attempt+'/report.json')
    report=json.loads(blob.download_blob().readall());save(folder/'capacity-attempts'/attempt/'report.json',report);save(folder/'capacity-report.json',report)
    print('Observed concurrent non-SQL handlers:',report['maximum_overlapping_handlers'],'; valid:',report['valid'])


def cleanup(cli,plan,folder):
    owned(cli,plan)
    app='sebs-capacity-'+plan['owner'][:12]
    targets=[('/providers/Microsoft.Web/sites/'+app,'2024-04-01'),('/providers/Microsoft.Web/serverfarms/capacity-flex','2024-04-01')]
    rows=[]
    for suffix,api in targets:
        uri=scope(plan)+suffix+'?api-version='+api
        live=cli.run(['rest','--method','get','--uri',uri],missing_ok=True)
        if live is not None:
            if live.get('tags',{}).get('sebs.parallel.owner')!=plan['owner']:raise ValueError('Capacity resource owner differs')
            cli.run(['rest','--method','delete','--uri',uri],json_output=False)
        remaining=cli.run(['rest','--method','get','--uri',uri],missing_ok=True)
        rows.append({'id':scope(plan)+suffix,'absent':remaining is None})
    result={'resources':rows,'all_absent':all(r['absent'] for r in rows),'benchmark_app_untouched':True,'checked_at':datetime.now(timezone.utc).isoformat()}
    save(folder/'capacity-cleanup.json',result)
    print('Temporary capacity app and plan absent:',result['all_absent'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('prepare','run','cleanup'))
    parser.add_argument('--state-dir',type=Path,required=True);parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file)
    plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:
        {'prepare':prepare,'run':run,'cleanup':cleanup}[args.command](cli,plan,args.state_dir)


if __name__=='__main__':main()

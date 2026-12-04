"""Frozen Azure attachment for the native SqlParallel experiment.

Uses SeBS HTTPTrigger and Result, not a second function-query coordinator.
Deployment and data preparation are outside this read-only attachment path.
"""
import copy
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request,urlopen

from sebs.azure.config import AzureResources
from sebs.azure.function import AzureFunction
from sebs.azure.triggers import HTTPTrigger
from sebs.faas.function import FunctionConfig
from sebs.utils import LoggingHandlers


class AzureReadClient:
    def __init__(self,subscription,account):
        from azure.identity import ClientSecretCredential,ManagedIdentityCredential
        if os.environ.get('AZURE_SECRET_APPLICATION_ID'):
            self.credential=ClientSecretCredential(os.environ['AZURE_SECRET_TENANT'],os.environ['AZURE_SECRET_APPLICATION_ID'],os.environ['AZURE_SECRET_PASSWORD'])
        else:self.credential=ManagedIdentityCredential()
        from azure.storage.blob import BlobServiceClient
        self.blob=BlobServiceClient('https://'+account+'.blob.core.windows.net',credential=self.credential)
        self.subscription=subscription
    def get(self,path):
        if not path.startswith('/subscriptions/'+self.subscription+'/'):raise ValueError('ARM lookup outside attachment subscription')
        token=self.credential.get_token('https://management.azure.com/.default').token
        request=Request('https://management.azure.com'+path,headers={'Authorization':'Bearer '+token})
        with urlopen(request,timeout=30) as response:return json.load(response)
    def head(self,container,key):return self.blob.get_blob_client(container,key).get_blob_properties()
    def code(self,account,container,key):
        from azure.storage.blob import BlobServiceClient
        blob=BlobServiceClient('https://'+account+'.blob.core.windows.net',credential=self.credential)
        digest=hashlib.sha256()
        for chunk in blob.get_blob_client(container,key).download_blob().chunks():digest.update(chunk)
        return digest.hexdigest()


def bind(experiment,data,output_dir,client=None,check_only=False):
    from sebs.experiments.sql_parallel import validate_settings
    from sebs.experiments.sql_attachment import FrozenSqlBenchmark,SnapshotConfig
    data=copy.deepcopy(data);settings=validate_settings(experiment.config.experiment_settings('sql-parallel'))
    output=Path(output_dir);directory=output/'sql-parallel'
    if not check_only and directory.exists() and any(directory.iterdir()):raise ValueError('Use a fresh output directory')
    if experiment.config.update_code or experiment.config.update_storage:raise ValueError('Attachment forbids code/storage updates')
    if data.get('schema_version')!=2 or data.get('provider')!='azure':raise ValueError('Expected frozen Azure attachment v2')
    snapshot=data['deployment'];subscription=data['subscription']
    if snapshot!={'name':'azure','region':data['region'],'credentials':{'subscription_id':subscription}}:
        raise ValueError('Azure snapshot differs or contains credentials')
    if settings['access-mode']!='azure' or data['input']['access_mode']!='azure':raise ValueError('Expected native Blob access')
    if (experiment.config.serialize()['architecture']!='x64' or settings['memory']!=4096
            or settings['threads']!=2 or settings['duckdb-memory-mb']!=1536):raise ValueError('Frozen Azure function allocation differs')
    if max(settings['workers'])>data['concurrency_budget']:raise ValueError('Workers exceed confirmed function concurrency budget')
    if hashlib.sha256(json.dumps(data['input'],sort_keys=True).encode()).hexdigest()!=data['input_identity']:
        raise ValueError('Frozen input identity differs')
    if any(q not in data['expected'] for q in settings['queries']):raise ValueError('Missing frozen reference answers')
    endpoint=urlsplit(data['endpoint'])
    if endpoint.scheme!='https' or endpoint.path!='/api/handler' or endpoint.query or endpoint.fragment:
        raise ValueError('Expected public-coordinate HTTPS endpoint without credentials')
    client=client or AzureReadClient(subscription,data['data_account'])
    app=client.get(data['app_id']+'?api-version=2024-04-01')
    prop=app['properties'];flex=prop['functionAppConfig'];scale=flex['scaleAndConcurrency']
    if ((app.get('tags') or {}).get('sebs.parallel.owner')!=data['owner'] or app['location'].replace(' ','').lower()!=data['region']
            or prop.get('state')!='Running' or prop['defaultHostName']!=endpoint.netloc
            or flex['runtime']!={'name':'python','version':'3.12'} or scale['instanceMemoryMB']!=4096
            or scale.get('alwaysReady') or scale.get('triggers',{}).get('http',{}).get('perInstanceConcurrency')!=1
            or scale['maximumInstanceCount']<max(settings['workers'])):
        raise ValueError('Live Azure hosting, owner or allocation differs')
    publication=client.get(data['publication_id']+'?api-version=2022-09-01')
    if publication['properties']['provisioningState']!='Succeeded':raise ValueError('Frozen native publication not successful')
    if client.code(data['code_account'],'artifacts',data['code_key'])!=data['code_sha256']:
        raise ValueError('Published artifact bytes differ')
    for item in data['input_objects']:
        head=client.head(data['input']['bucket']['bucket'],item['key'])
        if (head.size!=item['bytes'] or str(head.etag)!=item['etag'] or head.metadata.get('sebs_sha256')!=item['sha256']):
            raise ValueError('Frozen Azure input object changed')
    cfg=FunctionConfig.deserialize(data['function_config'])
    if cfg.memory!=4096 or str(cfg.runtime.version)!='3.12':raise ValueError('Native function metadata differs')
    function=AzureFunction(data['function_name'],'710.sql-query',data['code_sha256'],AzureResources.Storage(data['code_account'],''),cfg)
    trigger=HTTPTrigger(data['endpoint']);function.add_trigger(trigger)
    handlers=LoggingHandlers(filename=str(output/'out.log'))
    trigger.logging_handlers=handlers;experiment.logging_handlers=handlers
    experiment._settings=settings;experiment._input=copy.deepcopy(data['input']);experiment._input['queries']=settings['queries']
    experiment._function=function;experiment._trigger=trigger
    experiment._deployment=type('AzureInvocationContext',(),{'config':SnapshotConfig(snapshot)})()
    experiment._benchmark=FrozenSqlBenchmark(data['expected']);experiment._storage=None;experiment._out=directory
    if not check_only:directory.mkdir(parents=True,exist_ok=True)
    return {'status':'ATTACHMENT_READY','provider':'azure','function':function.name,'package_sha256':data['code_sha256'],
            'input_objects':len(data['input_objects']),'workers':settings['workers'],'benchmark_queries_submitted':0,
            'native_experiment':type(experiment).__name__,'native_trigger':type(trigger).__name__}

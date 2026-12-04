"""Native Azure attachment checks use read-only metadata and frozen inputs."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock,patch
from sebs.experiments.config import Config
from sebs.experiments.sql_parallel import SqlParallel
from sebs.experiments.sql_azure_attachment import bind
from sebs.azure.triggers import HTTPTrigger


def fixture():
    settings={'queries':['q6'],'workers':[1,2,4,8,16,32],'memory':4096,'threads':2,'duckdb-memory-mb':1536,'access-mode':'azure'}
    raw=json.loads((Path(__file__).resolve().parents[1]/'configs/sql-parallel-aws.example.json').read_text())['experiments']
    raw.update(update_code=False,update_storage=False)
    raw['sql-parallel']=settings
    config=Config.deserialize(raw)
    inputs={'bucket':{'bucket':'sebs-benchmarks-owned','input':'in','output':'out'},'tables':{'lineitem':['in/lineitem.parquet']},'scale_factor':10,'access_mode':'azure'}
    data={'schema_version':2,'provider':'azure','subscription':'sub','region':'swedencentral','owner':'owned',
          'deployment':{'name':'azure','region':'swedencentral','credentials':{'subscription_id':'sub'}},
          'data_account':'dataaccount','code_account':'codeaccount','code_key':'packages/code.zip','code_sha256':'codehash',
          'app_id':'/subscriptions/sub/resourceGroups/owned/providers/Microsoft.Web/sites/function',
          'publication_id':'/subscriptions/sub/resourceGroups/owned/providers/Microsoft.Resources/deployments/publish',
          'endpoint':'https://function.azurewebsites.net/api/handler','function_name':'function','concurrency_budget':32,
          'input':inputs,'input_identity':hashlib.sha256(json.dumps(inputs,sort_keys=True).encode()).hexdigest(),
          'input_objects':[{'key':'in/lineitem.parquet','bytes':1,'etag':'etag','sha256':'sha'}],
          'expected':{'q6':[[42]]},'function_config':{'architecture':'x64','memory':4096,'runtime':{'language':'python','version':'3.12'},'timeout':300}}
    app={'tags':{'sebs.parallel.owner':'owned'},'location':'swedencentral','properties':{'state':'Running','defaultHostName':'function.azurewebsites.net',
         'functionAppConfig':{'runtime':{'name':'python','version':'3.12'},'scaleAndConcurrency':{'instanceMemoryMB':4096,'maximumInstanceCount':32,'alwaysReady':[],
         'triggers':{'http':{'perInstanceConcurrency':1}}}}}}
    client=Mock();client.get.side_effect=lambda path:copy.deepcopy(app) if '/Microsoft.Web/sites/' in path else {'properties':{'provisioningState':'Succeeded'}}
    client.head.return_value=SimpleNamespace(size=1,etag='etag',metadata={'sebs_sha256':'sha'})
    client.code.return_value='codehash'
    return config,data,app,client


class AzureAttachmentTests(unittest.TestCase):
    def test_native_trigger_zero_query_check_and_no_credentials_in_snapshot(self):
        config,data,app,client=fixture();experiment=SqlParallel(config)
        with tempfile.TemporaryDirectory() as folder:
            result=bind(experiment,data,folder,client,check_only=True)
            self.assertEqual(result['status'],'ATTACHMENT_READY')
            self.assertIsInstance(experiment._trigger,HTTPTrigger)
            self.assertFalse((Path(folder)/'sql-parallel').exists())
            self.assertEqual(experiment._function.serialize()['function_storage']['connection_string'],'')
            self.assertEqual(result['benchmark_queries_submitted'],0)
        self.assertEqual({c[0] for c in client.mock_calls},{'get','head','code'})

    def test_changed_owner_hosting_or_input_is_rejected(self):
        for condition in ('owner','memory','concurrency','input','code'):
            config,data,app,client=fixture()
            if condition=='owner':app['tags']['sebs.parallel.owner']='foreign'
            if condition=='memory':app['properties']['functionAppConfig']['scaleAndConcurrency']['instanceMemoryMB']=2048
            if condition=='concurrency':app['properties']['functionAppConfig']['scaleAndConcurrency']['triggers']['http']['perInstanceConcurrency']=8
            if condition=='input':client.head.return_value.etag='changed'
            if condition=='code':client.code.return_value='changed'
            with tempfile.TemporaryDirectory() as folder,self.subTest(condition=condition),self.assertRaises(ValueError):bind(SqlParallel(config),data,folder,client,True)

    def test_secrets_and_over_budget_workers_rejected_before_live_metadata(self):
        for change in ('credentials','budget','endpoint'):
            config,data,app,client=fixture()
            if change=='credentials':data['deployment']['credentials']['password']='never serialize'
            if change=='budget':data['concurrency_budget']=16
            if change=='endpoint':data['endpoint']+='?code=private-key'
            with tempfile.TemporaryDirectory() as folder,self.assertRaises(ValueError):bind(SqlParallel(config),data,folder,client,True)
            client.get.assert_not_called()


if __name__=='__main__':unittest.main()

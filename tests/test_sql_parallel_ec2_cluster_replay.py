"""Offline full smoke adapter with fake private workers and native stage plans."""
import io
import json
from pathlib import Path
import tempfile
from threading import Lock
from types import ModuleType, SimpleNamespace
import unittest
import urllib.error
from unittest.mock import Mock, patch
import boto3

from evaluation.sql import parallel_ec2_cluster_replay as host
from evaluation.sql import parallel_ec2_cluster_worker as worker
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from sebs.experiments.sql_parallel import parallel_query


class FakeWorkers:
    def __init__(self,nodes,fail_join=False):
        self.nodes=nodes;self.counts={n['worker']:0 for n in nodes}
        self.calls=[];self.lock=Lock();self.fail_join=fail_join
    def open(self,request,timeout=None):
        index=int(request.host.split(':')[0].rsplit('.',1)[-1])
        node=self.nodes[index-1]
        assert request.get_header('Authorization')=='Bearer fixture-token'
        if request.full_url.endswith('/health'):
            body={**node['health'],'status':'ready','benchmark_queries_submitted':self.counts[index]}
        else:
            task=json.loads(request.data)
            with self.lock:
                first=self.counts[index]==0;self.counts[index]+=1;self.calls.append((index,task))
            if self.fail_join and task.get('stage')=='q12.join':
                raise urllib.error.HTTPError(request.full_url,500,'failure',{},None)
            if 'query' in task:result={'queries':{task['query']:[[42]]}}
            elif task['output']['type']=='rows':result={'rows':[[42]]}
            elif task['output']['type']=='partitions':
                result={'partitions':{str(p):['output/'+task['output']['prefix']+'-'+str(p)+'.parquet']
                                      for p in range(task['output']['count'])}}
            else:result={'key':'output/'+task['output']['prefix']+'.parquet'}
            body={'result':{'result':result,'measurement':{}},'worker':index,'first_request':first,'app_handler_s':.001}
        return io.BytesIO(json.dumps(body).encode())


class ReplayTests(unittest.TestCase):
    def settings(self):
        return {'run_id':'smoke-01','region':'us-east-1','bucket':'owned','report_prefix':'reports/run/',
                'secret_id':'secret-arn','stage_prefix':'sql-parallel-ec2/owner','input_objects':[],
                'nodes':[{'worker':i,'instance_id':'i-'+str(i),'ip':'10.0.0.'+str(i),
                          'health':{'worker':i,'package_sha256':'sha'}} for i in [1,2]],
                'input':{'tables':{'lineitem':['l1','l2'],'orders':['o1','o2']}},
                'expected':{q:[[42]] for q in ['q6','q1','q12']},
                'cases':host.cases('smoke',None,None,None,2)}

    def test_native_plan_source_and_schedules_are_reused(self):
        source=host.plan_source();namespace={};exec(source,namespace)
        self.assertEqual(namespace['schedule']({'queries':['q6'],'workers':[1,2],'repetitions':3}),
                         host.schedule({'queries':['q6'],'workers':[1,2],'repetitions':3}))
        self.assertEqual(len(host.cases('smoke',None,None,None,8)),6)
        self.assertEqual(len(host.cases('main',['q6','q1','q12'],[1,2,4,8],3,8)),45)
        with self.assertRaises(ValueError):host.cases('main',['q6'],[16],3,8)
        compile(host.REMOTE,'remote','exec')

    def run_fixture(self,folder,fail_join=False):
        settings=self.settings();(folder/'settings.json').write_text(json.dumps(settings))
        workers=FakeWorkers(settings['nodes'],fail_join)
        s3=Mock();secrets=Mock();secrets.get_secret_value.return_value={'SecretString':'fixture-token'}
        plans=ModuleType('plans');plans.parallel_query=parallel_query
        validation=ModuleType('validation');validation.rows_match=rows_match
        def client(name,**kwargs):
            self.assertIn(name,('s3','secretsmanager'))
            return {'s3':s3,'secretsmanager':secrets}[name]
        with patch.dict('sys.modules',{'plans':plans,'validation':validation}), \
             patch.object(boto3,'client',side_effect=client), \
             patch.object(worker.urllib.request,'build_opener',return_value=workers):
            state=worker.run(folder)
        return state,workers,s3

    def test_all_six_smoke_cases_validate_with_task_counter_reconciliation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);state,workers,s3=self.run_fixture(root)
            self.assertEqual(state['state'],'complete')
            self.assertEqual(state['valid'],6)
            tasks=json.loads((root/'tasks.json').read_text())
            self.assertEqual(len(tasks),16)
            self.assertEqual(sum(workers.counts.values()),16)
            journal=(root/'task-journal.jsonl').read_text()
            self.assertEqual(len(journal.splitlines()),16)
            self.assertNotIn('fixture-token',journal)
            self.assertTrue(any(task['request'].get('stage')=='q12.join' for task in tasks))
            self.assertTrue(any(task['request'].get('stage')=='q12.final' for task in tasks))
            self.assertTrue(all(not task['failure'] for task in tasks))
            self.assertEqual(json.loads((root/'environment.json').read_text())['after']['2']['benchmark_queries_submitted'],workers.counts[2])
            s3.head_object.assert_not_called()

    def test_join_failure_drains_stage_and_never_submits_final_or_retries(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);state,workers,s3=self.run_fixture(root,True)
            self.assertEqual(state['state'],'failed')
            self.assertEqual(state['completed'],5)
            self.assertEqual(sum(task.get('stage')=='q12.join' for _,task in workers.calls),2)
            self.assertFalse(any(task.get('stage')=='q12.final' for _,task in workers.calls))
            tasks=json.loads((root/'tasks.json').read_text())
            failed=[task for task in tasks if task['failure']]
            self.assertEqual(len(failed),2)
            self.assertTrue(all(task['outcome']=='response' and task['http_status']==500 for task in failed))
            self.assertIn('stages',json.loads((root/'runs.json').read_text())[-1])

    def test_health_accepts_prior_queries_but_rejects_changed_identity(self):
        self.assertTrue(worker.health_valid({'status':'ready','worker':1,'benchmark_queries_submitted':10},{'worker':1}))
        self.assertFalse(worker.health_valid({'status':'ready','worker':2,'benchmark_queries_submitted':0},{'worker':1}))
        self.assertFalse(worker.health_valid({'status':'ready','worker':1,'benchmark_queries_submitted':True},{'worker':1}))

    def test_smoke_submits_only_the_existing_driver_with_six_cases(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);settings=self.settings();nodes=settings['nodes']
            plan={'max_workers':2,'worker_counts':[1,2],'region':'us-east-1','foundation_dir':'foundation',
                  'owner':'owner','artifact_bucket':'owned','driver_id':'driver',
                  'input':settings['input'],'input_objects':[],'stage_prefix':settings['stage_prefix'],
                  'secret_id':'secret-arn','expected':settings['expected'],'reference_sources':[],
                  'package_sha256':'sha','allocation':{'memory':3008,'threads':2,'duckdb-memory-mb':1536}}
            outputs=[]
            for node in nodes:
                outputs += [{'OutputKey':'Worker'+str(node['worker'])+'Id','OutputValue':node['instance_id']},
                            {'OutputKey':'Worker'+str(node['worker'])+'Ip','OutputValue':node['ip']}]
            (root/'driver-readiness.json').write_text(json.dumps({'all_ready':True,'report':{'installation':'install'}}))
            (root/'installation.json').write_text(json.dumps({'installation':'install','workers':nodes}))
            clients={name:Mock() for name in ['cloudformation','s3','ssm']}
            clients['ssm'].send_command.return_value={'Command':{'CommandId':'fixture'}}
            with patch.object(host,'context',return_value=(root,plan,clients.__getitem__,root/'runs/smoke-01')),                  patch.object(host,'owned_stack',return_value={'StackStatus':'CREATE_COMPLETE','Outputs':outputs}),                  patch.object(host,'require_idle'):
                host.start(root,'smoke-01',kind='smoke')
            self.assertEqual(clients['ssm'].send_command.call_args.kwargs['InstanceIds'],['driver'])
            self.assertEqual(clients['s3'].put_object.call_count,4)
            saved=json.loads((root/'runs/smoke-01/settings.json').read_text())
            self.assertEqual(len(saved['cases']),6)
            self.assertEqual(saved['tasks_per_vm'],1)
            self.assertFalse(saved['profile'])
            self.assertIn('inactive workers',saved['cost_scope'])

    def test_duplicate_start_never_submits(self):
        with tempfile.TemporaryDirectory() as folder:
            client=Mock()
            with patch.object(host,'context',return_value=(Path(folder),{},client,Path(folder))):
                host.start(Path(folder),'run')
            client.assert_not_called()


if __name__=='__main__':unittest.main()

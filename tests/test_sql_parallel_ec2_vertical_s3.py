"""Whole-query diagnostic coverage, resource identity and request-counter boundaries."""
import copy
import unittest
from pathlib import Path
from evaluation.sql import parallel_ec2_vertical_s3 as host
from evaluation.sql.parallel_ec2_vertical import profiles


class VerticalS3Tests(unittest.TestCase):
    def fixture(self,vcpus):
        selected=profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2},vcpus)
        settings={'profiles':selected,'health':{'package_sha256':'frozen'},'expected':{q:[[42]] for q in ('q6','q1','q12')}}
        state={'state':'complete','completed':15,'valid':15}
        health={'package_sha256':'frozen','benchmark_queries_submitted':45}
        environment={'before':health,'after':copy.deepcopy(health)}
        records=[]
        for p in selected:
            for query in ('q6','q1','q12'):
                measurement={'get_requests':3,'head_requests':1,'s3_requests':{
                    'duckdb_http':[{'method':'GET','status':'206','count':3},{'method':'HEAD','status':'200','count':1}], 'sdk':{}}}
                records.append({'query':query,'profile':p,'valid':True,'cpu_max':str(vcpus*100000)+' 100000',
                    'memory_max':str(p['container_memory_mib']*1024*1024),
                    'response':{'result':{'queries':{query:[[42]]}},'measurement':{'queries':{query:measurement}}}})
        return settings,state,records,environment

    def test_both_vms_cover_every_query_and_profile(self):
        for vcpus in (16,32):
            args=self.fixture(vcpus);rows=host.validate_records(*args)
            self.assertEqual(len(rows),15)
            self.assertEqual({r['profile']['container_cpus'] for r in rows},{vcpus})
            self.assertTrue(all(r['get']==3 and r['head']==1 and r['put']==0 for r in rows))

    def test_incomplete_answers_resource_drift_and_side_effects_are_rejected(self):
        for problem in ('missing','duplicate','wrong_cpu','wrong_memory','answer','counter','write','service'):
            with self.subTest(problem=problem):
                settings,state,records,environment=self.fixture(32)
                records=copy.deepcopy(records);first=records[0]
                if problem=='missing':records.pop()
                elif problem=='duplicate':records[-1]=copy.deepcopy(first)
                elif problem=='wrong_cpu':first['cpu_max']='1600000 100000'
                elif problem=='wrong_memory':first['memory_max']='1'
                elif problem=='answer':first['response']['result']['queries'][first['query']]=[[99]]
                elif problem=='counter':first['response']['measurement']['queries'][first['query']]['get_requests']=4
                elif problem=='write':first['response']['measurement']['queries'][first['query']]['s3_requests']['sdk']={
                    'PutObject':{'api_calls':1,'http_attempts':1,'http_statuses':{'200':1}}}
                else:environment['after']['benchmark_queries_submitted']+=1
                with self.assertRaises(ValueError):host.validate_records(settings,state,records,environment)

    def test_remote_script_uses_disposable_containers_without_restarting_service(self):
        compile(host.REMOTE,'vertical-s3-host','exec')
        self.assertIn("'docker','run'",host.REMOTE)
        self.assertNotIn('systemctl',host.REMOTE)
        self.assertIn("job.mkdir(exist_ok=False)",host.REMOTE)
        self.assertIn("'--memory-swap'",host.REMOTE)
        self.assertIn("'--cpus',str(first['container_cpus'])",host.REMOTE)
        worker=Path(host.__file__).with_name('parallel_ec2_vertical_s3_worker.py').read_text()
        compile(worker,'vertical-s3-worker','exec')
        self.assertIn('profile=True,s3_accounting=True',worker)


if __name__=='__main__':unittest.main()

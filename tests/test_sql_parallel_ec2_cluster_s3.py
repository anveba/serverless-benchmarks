"""S3 diagnostic preserves the complete native plans, drains failures and never retries."""
import copy
import unittest
from evaluation.sql.parallel_ec2_cluster_s3 import execute_cases, program, TASK_PROGRAM, HOST_PROGRAM


class DiagnosticTests(unittest.TestCase):
    def settings(self):
        return {'queries':['q6','q1','q12'],'workers':[1,2,4,8],
                'nodes':[{'worker':i} for i in range(1,9)],'run_id':'test',
                'input':{'tables':{'lineitem':['l'+str(i) for i in range(33)],
                                   'orders':['o'+str(i) for i in range(9)]}},
                'stage_prefix':'owned','expected':{q:[[42]] for q in ['q6','q1','q12']}}

    def response(self,node,task_id,task):
        kind=task['output']['type'];result={};objects=0
        if kind=='object':result={'key':task['output']['prefix']+'/data'};objects=1
        elif kind=='rows':result={'rows':[[42]]}
        else:
            result={'partitions':{str(i):[task['output']['prefix']+'/'+str(i)] for i in range(task['output']['count'])}}
            objects=task['output']['count']
        measurement={'get_requests':1,'head_requests':0,'s3_requests':{
            'duckdb_http':[{'method':'GET','status':'206','count':1}],
            'sdk':{'PutObject':{'api_calls':objects,'http_attempts':objects,'http_statuses':{'200':objects}}}}}
        return {'state':'complete','response':{'result':result,'measurement':measurement}}

    def test_all_twelve_plans_and_receipts(self):
        snapshots=[]
        runs,tasks=execute_cases(self.settings(),self.response,lambda r,t,c:snapshots.append((len(r),len(t),c)))
        self.assertEqual(len(runs),12)
        self.assertEqual(len(tasks),87)
        self.assertTrue(all(r['valid'] for r in runs))
        self.assertEqual({r['workers'] for r in runs},{1,2,4,8})
        self.assertEqual(len(set(t['task_id'] for t in tasks)),87)
        self.assertTrue(all(t['worker']<=int(t['run_id'].split('-w')[1]) for t in tasks))
        self.assertEqual(snapshots[-1],(12,87,None))

    def test_stage_failure_drains_and_stops_without_retries(self):
        settings=self.settings();settings.update(queries=['q6'],workers=[2]);calls=[];snapshots=[]
        def dispatch(node,identifier,task):
            calls.append(identifier)
            if node['worker']==1:raise RuntimeError('unknown outcome')
            return self.response(node,identifier,task)
        with self.assertRaisesRegex(RuntimeError,'no query retried'):
            execute_cases(settings,dispatch,lambda r,t,c:snapshots.append((len(r),len(t))))
        self.assertEqual(len(calls),2)
        self.assertEqual(len(set(calls)),2)
        self.assertTrue(all('partial' in c for c in calls))
        self.assertEqual(snapshots[-1],(0,1))

    def test_remote_sources_compile_and_no_container_replacement(self):
        request={'root':'/owned','config_sha256':'hash','task':None}
        compile(program(request),'<host>','exec')
        compile(TASK_PROGRAM,'<task>','exec')
        self.assertIn("'docker','exec'",HOST_PROGRAM)
        self.assertNotIn("'docker','run'",HOST_PROGRAM)
        self.assertIn("marker.open('x')",HOST_PROGRAM)
        self.assertIn('benchmark_queries_submitted',HOST_PROGRAM)


if __name__=='__main__':unittest.main()

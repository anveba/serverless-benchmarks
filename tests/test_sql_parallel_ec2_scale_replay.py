"""32-VM replay keeps physical placement, counts every task and uses the native plans."""
import contextlib
import io
import json
from pathlib import Path
import tempfile
from types import ModuleType
import unittest
from unittest.mock import Mock,patch
import boto3
from evaluation.sql import parallel_ec2_scale_replay as host
from evaluation.sql import parallel_ec2_cluster_worker as worker
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from sebs.experiments.sql_parallel import parallel_query
from tests import test_sql_parallel_ec2_cluster_replay as fixtures


class ScaleReplayTests(unittest.TestCase):
    def settings(self):
        settings=fixtures.ReplayTests().settings()
        settings.update(run_id='scaling-32-01',nodes=[
            {'worker':i,'instance_id':'i-'+str(i),'ip':'10.0.0.'+str(i),'health':{'worker':i,'package_sha256':'sha'}}
            for i in range(1,33)],input={'tables':{'lineitem':['l'+str(i) for i in range(33)],
                                                 'orders':['o'+str(i) for i in range(9)]}},
                        cases=host.cases('main',['q6','q1','q12'],[8,16,32],3,32))
        return settings

    def test_complete_thirty_six_case_replay_on_thirty_two_distinct_workers(self):
        settings=self.settings()
        self.assertEqual(len(settings['cases']),36)
        workers=fixtures.FakeWorkers(settings['nodes'])
        s3=Mock();secrets=Mock();secrets.get_secret_value.return_value={'SecretString':'fixture-token'}
        plans=ModuleType('plans');plans.parallel_query=parallel_query
        validation=ModuleType('validation');validation.rows_match=rows_match
        def client(name,**kwargs):
            self.assertIn(name,('s3','secretsmanager'))
            return {'s3':s3,'secretsmanager':secrets}[name]
        with tempfile.TemporaryDirectory() as folder,contextlib.redirect_stdout(io.StringIO()):
            root=Path(folder);(root/'settings.json').write_text(json.dumps(settings))
            with patch.dict('sys.modules',{'plans':plans,'validation':validation}), \
                 patch.object(boto3,'client',side_effect=client), \
                 patch.object(worker.urllib.request,'build_opener',return_value=workers):
                state=worker.run(root)
            self.assertEqual(state['state'],'complete')
            self.assertEqual(state['valid'],36)
            tasks=json.loads((root/'tasks.json').read_text())
            self.assertEqual(len(tasks),786)
            self.assertEqual(sum(workers.counts.values()),786)
            self.assertEqual(set(i for i,t in workers.calls),set(range(1,33)))
            self.assertTrue(all(not t['failure'] for t in tasks))
            self.assertEqual(len((root/'task-journal.jsonl').read_text().splitlines()),786)
            environment=json.loads((root/'environment.json').read_text())
            self.assertEqual(len(environment['after']),32)

    def test_schedule_bounds_and_remote_control_compile(self):
        with self.assertRaises(ValueError):host.cases('main',['q6'],[32],3,16)
        with self.assertRaises(ValueError):host.cases('main',['q6'],[64],3,32)
        compile(host.REMOTE,'scale-control','exec')
        self.assertIn(".run-lock",host.REMOTE)
        self.assertIn("assert not job.exists()",host.REMOTE)


if __name__=='__main__':unittest.main()

"""Reprice EC2 diagnostic receipts and reject counter, allocation and environment drift."""
import contextlib
import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from evaluation.sql.parallel_ec2_cluster_s3 import execute_cases
from evaluation.sql.parallel_four_way_costs import ec2_stage_request_costs
from tests import test_sql_parallel_ec2_cluster_s3 as fixtures


class EC2S3CostsTests(unittest.TestCase):
    def test_cost_coverage_and_corrupt_evidence(self):
        fixture=fixtures.DiagnosticTests();settings=fixture.settings()
        settings.update(workers=[1],owner='owned',allocation={'memory':3008},package_sha256='frozen',
                        input_objects=[],profile=True,s3_accounting=True)
        health={'benchmark_queries_submitted':0,'package_sha256':'frozen'}
        def dispatch(node,identifier,task):
            receipt=fixture.response(node,identifier,task)
            receipt.update(worker=node['worker'],cpu_max='200000 100000',memory_max=str(3008*1024*1024),
                           health_before=health,health_after=health)
            return receipt
        with contextlib.redirect_stdout(io.StringIO()):
            runs,tasks=execute_cases(settings,dispatch,lambda *args:None)
        environment=[{'worker':i,'state':'complete','health_before':health,'health_after':health} for i in range(1,9)]
        values={'settings.json':settings,'status.json':{'state':'complete','completed':3,'valid':3,'total':3},
                'runs.json':runs,'tasks.json':tasks,'environment-before.json':environment,'environment-after.json':environment}
        plan={**settings,'worker_counts':[1],'max_workers':8}
        rates={'read':{'usd_per_unit':.0000004},'write':{'usd_per_unit':.000005}}
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            def write(data):
                for name,value in data.items():(root/name).write_text(json.dumps(value))
            write(values)
            costs,evidence=ec2_stage_request_costs(root,plan,rates)
            self.assertEqual(len(costs),3)
            self.assertAlmostEqual(costs[('q6','parallel',1)],2*.0000004+.000005)
            self.assertEqual(len(evidence['diagnostic_rows']),3)
            for problem in ['counter','cpu','concurrent','duplicate','missing_task']:
                with self.subTest(problem=problem):
                    bad=json.loads(json.dumps(values))
                    if problem=='counter':bad['tasks.json'][0]['counts']['get']+=1
                    elif problem=='cpu':bad['tasks.json'][0]['receipt']['cpu_max']='100000 100000'
                    elif problem=='concurrent':bad['environment-after.json'][0]['health_after']['benchmark_queries_submitted']=1
                    elif problem=='duplicate':bad['tasks.json'][1]['task_id']=bad['tasks.json'][0]['task_id']
                    elif problem=='missing_task':bad['tasks.json'].pop()
                    write(bad)
                    with self.assertRaises(ValueError):ec2_stage_request_costs(root,plan,rates)


if __name__=='__main__':unittest.main()

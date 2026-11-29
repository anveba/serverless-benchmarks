"""Cost scope boundaries: known zero is distinct from unknown; idle VMs count."""
import json
from pathlib import Path
import tempfile
import unittest
from evaluation.sql.parallel_four_way_costs import allocation_cost, subtotal, ec2_rows, markdown, merge_request_costs


class FourWayCostsTests(unittest.TestCase):
    def test_repeated_diagnostic_controls_are_weighted(self):
        def report(n, cost, workers=1):
            return {'diagnostic_rows': [{'query': 'q6', 'mode': 'single' if workers==1 else 'parallel',
                                        'workers': workers, 'diagnostic_n': n, 's3_requests_usd': cost}]}
        rows=merge_request_costs([report(2,.001),report(1,.004),report(1,.003,16)])
        self.assertAlmostEqual(rows[('q6','single',1)],.002)
        self.assertEqual(rows[('q6','parallel',16)],.003)
        self.assertNotIn(('q6','parallel',2),rows)

    def test_allocation_counts_workers_and_time(self):
        self.assertAlmostEqual(allocation_cost(.1,8,3600),.8)
        self.assertAlmostEqual(allocation_cost(.1,1,3600),.1)
        self.assertAlmostEqual(allocation_cost(.1,8,60),.8/60)
        for workers in [0,True,-1]:
            with self.assertRaises(ValueError):allocation_cost(.1,workers,1)

    def test_unknown_s3_is_not_a_zero_charge(self):
        self.assertIsNone(subtotal(.001,None))
        self.assertEqual(subtotal(.001,0),.001)
        self.assertEqual(subtotal(.001,.002),.003)

    def test_every_ec2_row_is_kept_and_unattributed_tasks_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);run=root/'runs/test';out=run/'collected';out.mkdir(parents=True)
            (run/'settings.json').write_text('{"physical_worker_pool":8}')
            values={'status.json':{'state':'complete','valid':1,'total':1},
                    'runs.json':[{'run_id':'r','query':'q6','mode':'parallel','workers':1,'client_s':2,'valid':True}],
                    'tasks.json':[{'run_id':'r','stage':'partial','task':0,'failure':False}]}
            for name,value in values.items():(out/name).write_text(json.dumps(value))
            rows,state,settings,sources=ec2_rows(root,'test')
            self.assertEqual(rows[0]['workers'],1)
            self.assertEqual(settings['physical_worker_pool'],8)
            values['tasks.json'][0]['run_id']='unattributed'
            (out/'tasks.json').write_text(json.dumps(values['tasks.json']))
            with self.assertRaises(ValueError):ec2_rows(root,'test')

    def test_render_exposes_missing_costs_and_real_pool_allocation(self):
        data={'scope':'partial costs','worker_hourly_usd':.1,'driver_hourly_usd':.1,
              'rows':[{'query':'q6','platform':'ec2','mode':'parallel','workers':8,'observations':3,
                       'mean_s':1,'backend_usd_per_query':.001,'diagnostic_s3_usd_per_query':None,
                       'modeled_backend_plus_s3_usd':None}],
              'periodic_models':[], 'ec2_observation_allocation':{'validated_queries':45,'seconds':100,
                  'provisioned_worker_vms':8,'worker_pool_allocation_usd':.02,'driver_allocation_usd':.01,
                  'allocation_total_usd':.03,'scope':'observation window only'},
              'notes':['Unknowns are not zero']}
        text=markdown(data)
        self.assertIn('N/A | N/A',text)
        self.assertIn('8 allocated worker VMs',text)
        self.assertIn('observation window only',text)


if __name__=='__main__':unittest.main()

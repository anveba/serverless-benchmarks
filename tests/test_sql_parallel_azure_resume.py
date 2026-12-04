import copy
import unittest
from evaluation.sql.parallel_azure_pool import validate_pool_count
from evaluation.sql.parallel_azure_safety import prepare
from tests import test_sql_parallel_azure_safety as safety_tests

class ResumeTests(unittest.TestCase):
 def test_physical_limit_does_not_restrict_function_count(self):
  plan={'distributed_vm_max_workers':16,'settings':{'workers':[1,2,4,8,16,32]}}
  validate_pool_count(plan,16)
  with self.assertRaises(ValueError):validate_pool_count(plan,32)
  self.assertEqual(plan['settings']['workers'][-1],32)
 def test_prior_spend_counts_against_ceiling(self):
  base=safety_tests.SafetyTests();base.setUp();plan=copy.deepcopy(base.plan)
  plan.update(distributed_vm_max_workers=16,prior_spend_reservation_usd=15)
  r=prepare(plan,base.now)['reservation_usd']
  self.assertEqual(r['prior_phase_reservation'],15)
  self.assertAlmostEqual(r['total'],sum(r[k] for k in ('vms','functions','contingency','prior_phase_reservation')))
  plan['prior_spend_reservation_usd']=40
  with self.assertRaises(ValueError):prepare(plan,base.now)

 def test_billing_recovery_has_no_query_worker_capacity(self):
  with self.assertRaises(ValueError):validate_pool_count({'billing_recovery':{'native_task_limit':597}},8)
 def test_billing_recovery_reserves_one_driver_and_bounded_executions(self):
  from datetime import timedelta
  base=safety_tests.SafetyTests();base.setUp();plan=copy.deepcopy(base.plan)
  plan['billing_recovery']={'native_task_limit':597,'function_timeout_s':300,'observations_per_cell':3,'cells':[{}]*8,'phase_ceiling_usd':25}
  result=prepare(plan,base.now)
  self.assertEqual(result['planned_function_tasks'],597)
  self.assertEqual(result['hard_stop_utc'],(base.now+timedelta(minutes=90)).isoformat())
  self.assertAlmostEqual(result['reservation_usd']['vms'],1.5*plan['prices']['USD']['vm_hourly']['Standard_D2s_v5'])
  plan['billing_recovery']['native_task_limit']=598
  with self.assertRaises(ValueError):prepare(plan,base.now)

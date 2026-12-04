import unittest
from evaluation.sql.parallel_azure_meters import total
class MeterTests(unittest.TestCase):
 def response(self,points):
  return {'value':[{'name':{'value':'meter'},'timeseries':[{'data':points}]}]}
 def test_adjacent_window_does_not_double_bill_endpoint(self):
  points=[{'timeStamp':'2026-12-04T02:00:00Z','total':3},{'timeStamp':'2026-12-04T02:01:00Z','total':7}]
  begin=1796349600
  from datetime import datetime,timezone
  begin=datetime(2026,12,4,2,tzinfo=timezone.utc).timestamp()
  self.assertEqual(total(self.response(points),'meter',begin,begin+60),3)
  self.assertEqual(total(self.response(points),'meter',begin+60,begin+120),7)
 def test_missing_and_duplicate_usage_remain_unknown(self):
  from datetime import datetime,timezone
  begin=datetime(2026,12,4,2,tzinfo=timezone.utc).timestamp()
  point={'timeStamp':'2026-12-04T02:00:00Z','total':3}
  self.assertIsNone(total(self.response([point,point]),'meter',begin,begin+60))
  self.assertIsNone(total(self.response([]),'meter',begin,begin+60))

class PollRetryTests(unittest.TestCase):
 def test_only_explicit_monitor_throttle_is_retryable(self):
  from evaluation.sql.parallel_azure_job_worker import native_metric_totals,MonitoringThrottled
  raw={'value':[{'name':{'value':'count'},'errorCode':'Throttled','timeseries':[]}]}
  with self.assertRaises(MonitoringThrottled):native_metric_totals(raw,['count'])
  raw['value'][0]['errorCode']='BadRequest'
  with self.assertRaises(ValueError):native_metric_totals(raw,['count'])
 def test_duplicate_points_cannot_double_bill(self):
  from evaluation.sql.parallel_azure_job_worker import native_metric_totals
  point={'timeStamp':'2026-12-04T02:00:00Z','total':1}
  raw={'value':[{'name':{'value':'count'},'timeseries':[{'data':[point,point]}]}]}
  with self.assertRaises(ValueError):native_metric_totals(raw,['count'])

class PartialExtractionTests(unittest.TestCase):
 def test_partial_costs_require_explicit_mode_and_three_preserved_closure_polls(self):
  import json,tempfile
  from pathlib import Path
  from evaluation.sql.parallel_azure_meters import METRICS,extract
  with tempfile.TemporaryDirectory() as name:
   root=Path(name);job=root/'jobs/run/collected';cell=job/'cell-00/output/sql-parallel';cell.mkdir(parents=True)
   def put(path,data):
    path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(data))
   before=dict.fromkeys(METRICS,0);after=dict(before);after[METRICS[0]]=3;after[METRICS[1]]=3072000
   window={'state':'complete','query':'q6','mode':'single','workers':1,'before_meters':before,'after_meters':after,'meter_delta':after,'expected_executions':3,'request_begin_unix':1,'request_end_unix':2,'closed_at_unix':3,'closure_rule':'stable'}
   put(job/'driver-status.json',{'state':'failed'});put(job/'meter-windows.json',[window,{'state':'running'}]);put(job/'meter-baseline.json',{'anchor_unix':0,'totals':before})
   put(cell/'runs.json',[{'run_id':i,'valid':True,'client_s':1} for i in range(3)])
   put(cell/'tasks.json',[{'run_id':i,'failure':False,'cold_start':False} for i in range(3)])
   raw={'value':[{'name':{'value':key},'timeseries':[{'data':[{'timeStamp':'2026-12-04T02:00:00Z','total':value}]}]} for key,value in after.items()]}
   for i in range(3):put(job/'meter-polls'/f'cell-00-{i:02}.json',raw)
   plan={'prices':{'USD':{'records':{'function_compute':{'retailPrice':0.000026},'function_requests':{'retailPrice':0.000004}}}}}
   with self.assertRaises(ValueError):extract(plan,root,'run')
   rows=extract(plan,root,'run',allow_partial=True)
   self.assertEqual(len(rows),1);self.assertEqual(rows[0]['gb_seconds_per_query'],1)
   self.assertFalse(json.loads((root/'latest-function-costs.json').read_text())['all_aligned'])
   raw['value'][0]['timeseries'][0]['data'][0]['total']=4
   put(job/'meter-polls/cell-00-02.json',raw)
   with self.assertRaises(ValueError):extract(plan,root,'run',allow_partial=True)

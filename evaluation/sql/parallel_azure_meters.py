"""Read native Flex meters for disjoint complete-query billing cells; no SQL."""
import argparse,json,math
from datetime import datetime,timezone
from pathlib import Path
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_safety import scope
from evaluation.sql.parallel_azure_plan import save
from sebs.azure.control import AzureControl
METRICS=('OnDemandFunctionExecutionCount','OnDemandFunctionExecutionUnits','AlwaysReadyFunctionExecutionCount','AlwaysReadyFunctionExecutionUnits','AlwaysReadyUnits')

def stamp(t):return datetime.fromtimestamp(t,timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

def total(response,name,begin,end):
 metrics=[m for m in response.get('value',[]) if m.get('name',{}).get('value')==name]
 if len(metrics)!=1 or metrics[0].get('errorCode','Success')!='Success':return None
 series=metrics[0].get('timeseries',[])
 if len(series)!=1:return None
 values=[];seen=set()
 for point in series[0].get('data',[]):
  t=datetime.fromisoformat(point['timeStamp'].replace('Z','+00:00')).timestamp()
  if not begin<=t<end:continue
  if t in seen:return None
  seen.add(t);value=point.get('total')
  if value is None:continue
  if type(value) not in (int,float) or not math.isfinite(value) or value<0:return None
  values.append(value)
 return sum(values) if values else None

def extract(plan,folder,runid,allow_partial=False):
 import hashlib
 folder=Path(folder);job=folder/'jobs'/runid/'collected'
 status=json.loads((job/'driver-status.json').read_text())
 if status['state']!='complete' and not allow_partial:raise ValueError('Collect the complete billing cohort first')
 windows=json.loads((job/'meter-windows.json').read_text())
 expected_cells=len(plan['billing_recovery']['cells']) if plan.get('billing_recovery') else 21
 complete=[w for w in windows if w['state']=='complete' and 'meter_delta' in w]
 if not allow_partial and (len(windows)!=expected_cells or len(complete)!=expected_cells):raise ValueError('Incomplete cumulative billing cells')
 if windows[:len(complete)]!=complete:raise ValueError('Closed cells must form an uninterrupted prefix')
 windows=complete
 baseline=json.loads((job/'meter-baseline.json').read_text());anchor=baseline['anchor_unix'];previous=baseline['totals']
 destination=folder/'cost-evidence'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ');destination.mkdir(parents=True)
 rows=[]
 for i,w in enumerate(windows):
  cell=job/('cell-'+str(i).zfill(2))/'output/sql-parallel'
  tasks=json.loads((cell/'tasks.json').read_text());runs=json.loads((cell/'runs.json').read_text())
  if len(runs)!=3 or not all(r.get('valid') for r in runs) or any(t.get('failure') for t in tasks):raise ValueError('Invalid cell answers/tasks')
  if w['before_meters']!=previous:raise ValueError('Cumulative usage chain differs')
  polls=sorted((job/'meter-polls').glob('cell-'+str(i).zfill(2)+'-*.json'))
  if len(polls)<3:raise ValueError('Insufficient stable closure evidence')
  sources=[]
  for path in polls[-3:]:
   raw=json.loads(path.read_text());actual={n:total(raw,n,anchor,1e20) for n in METRICS}
   if actual!=w['after_meters']:raise ValueError('Native closure totals differ from preserved metric responses')
   sources.append({'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
  delta={n:w['after_meters'][n]-previous[n] for n in METRICS}
  aligned=delta==w['meter_delta'] and delta[METRICS[0]]==len(tasks)==w['expected_executions'] and delta[METRICS[1]]>0 and all(delta[n]==0 for n in METRICS[2:])
  if not aligned:raise ValueError('Native usage does not reconcile; no cost inferred')
  gb=delta[METRICS[1]]/1024000;prices=plan['prices']['USD']['records']
  usd=(gb*prices['function_compute']['retailPrice']+len(tasks)*prices['function_requests']['retailPrice']/10)/3
  row={k:w[k] for k in ('query','mode','workers','request_begin_unix','request_end_unix','closed_at_unix','closure_rule')}
  temperature={'warm':0,'cold':0,'unknown':0}
  for run in runs:
   flags=[t.get('cold_start') for t in tasks if t['run_id']==run['run_id']]
   temperature['cold' if any(f is True for f in flags) else 'warm' if flags and all(f is False for f in flags) else 'unknown']+=1
  row['cohort_temperature_counts']=temperature
  row.update(expected_executions=len(tasks),meter_delta=delta,native_alignment=True,gb_seconds_per_query=gb/3,
   function_usd_per_query=usd,observations=3,mean_client_s=sum(r['client_s'] for r in runs)/3,closure_evidence=sources)
  rows.append(row);previous=w['after_meters']
  save(destination/'function-costs.json',{'rows':rows,'meter_definition_source':'https://learn.microsoft.com/en-us/azure/azure-functions/monitor-functions-reference','scope':'Native cumulative usage increments after execution-count reconciliation and stable publication; estimated gross compute/execution charges, not an invoice. All observations in this separate billing cohort; primary latency campaign separate. Credits/free tier/taxes excluded.'})
  print(w['query'],w['mode'],w['workers'],'native alignment: True',flush=True)
 save(folder/'latest-function-costs.json',{'directory':str(destination),'all_aligned':len(rows)==expected_cells and status['state']=='complete','aligned_configurations':len(rows),'expected_configurations':expected_cells,'cohort_state':status['state']})
 print('Saved native billing evidence:',destination)
 return rows

def collect(cli,plan,folder,runid):
 owned(cli,plan)
 return extract(plan,folder,runid)


def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--credentials-file',type=Path);a.add_argument('--offline',action='store_true');a.add_argument('--allow-partial',action='store_true');a.add_argument('--run-id',required=True)
 x=a.parse_args();p=json.loads((x.state_dir/'plan.json').read_text())
 if x.offline:extract(p,x.state_dir,x.run_id,x.allow_partial)
 else:
  if x.allow_partial:raise ValueError('Partial extraction is offline only')
  if x.credentials_file is None:raise ValueError('Live collection needs credentials')
  credentials(x.credentials_file)
  with AzureControl(p['subscription']) as c:collect(c,p,x.state_dir,x.run_id)
if __name__=='__main__':main()

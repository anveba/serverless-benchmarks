"""Offline 69-cell Azure comparison, keeping measured usage and models distinct."""
import argparse,csv,hashlib,io,json
from pathlib import Path
from statistics import mean,median
from evaluation.sql.parallel_azure_plan import save
ROOT=Path(__file__).resolve().parents[2]


def read(path):return json.loads(Path(path).read_text())
def key(row):return (row['query'],row['mode'],row['workers'],row.get('profile',{}).get('name','native-2-thread') if isinstance(row.get('profile',{}),dict) else row['profile'])

def campaign(root,runid,native=False,partial=False):
 folder=root/'jobs'/runid/'collected';state=read(folder/'driver-status.json')
 if not partial and state['state']!='complete':raise ValueError('Incomplete campaign '+runid)
 data=folder/'output/sql-parallel' if native else folder
 runs=read(data/'runs.json');tasks=read(data/'tasks.json')
 selected=[r for r in runs if r.get('valid') is True]
 if not partial and len(selected)!=len(runs):raise ValueError('Invalid primary observations')
 groups={}
 for row in selected:
  group=groups.setdefault(key(row),[]);joined=[t for t in tasks if t['run_id']==row['run_id']]
  if not joined or any(t['failure'] for t in joined):raise ValueError('Incomplete task set for valid observation')
  flags=[t.get('cold_start') if native else t.get('first_request') for t in joined]
  group.append(dict(row,warm=all(f is False for f in flags),task_records=joined))
 return groups,[folder/'driver-status.json',data/'runs.json',data/'tasks.json']


def diagnostic(groups):
 result={}
 for k,observations in groups.items():
  if len(observations)!=1:raise ValueError('Expected one request diagnostic per cell')
  operations={};uploads=0
  for task in observations[0]['task_records']:
   counter=task['response'].get('blob_accounting')
   if not counter or counter.get('errors')!=0:raise ValueError('Missing complete Blob request counter')
   native_result=task['response']['result']
   expected_uploads=sum(len(v) for v in native_result.get('partitions',{}).values())+(1 if 'key' in native_result else 0)
   if counter['completed_uploads']!=expected_uploads:raise ValueError('Blob upload count differs from native output keys')
   counts=counter['operations']
   if counts.get('PutBlob',0)+counts.get('PutBlockList',0)!=expected_uploads:raise ValueError('Completed upload operations differ')
   if set(counts)-{'GetBlob','GetBlobProperties','PutBlob','PutBlock','PutBlockList','ListBlobs'}:raise ValueError('Unknown Blob operation')
   if sum(counts.values())!=counter['http_requests']:raise ValueError('Diagnostic HTTP totals differ')
   for name,count in counts.items():
    if type(count) is not int or count<0:raise ValueError('Invalid request count')
    operations[name]=operations.get(name,0)+count
   uploads+=counter['completed_uploads']
  result[k]={'operations':operations,'completed_uploads':uploads,'observations':1}
 return result


def generate(root,output,allow_partial=False):
 root=Path(root);plan=read(root/'plan.json');sources=[root/'plan.json'];rows=[]
 evidence=read(root/'latest-function-costs.json')
 if not evidence['all_aligned'] and not allow_partial:raise ValueError('Native Function billing has not reconciled')
 costs_path=Path(evidence['directory'])/'function-costs.json';costs={(r['query'],r['mode'],r['workers']):r for r in read(costs_path)['rows']};sources.append(costs_path)
 catalogs=read(root/'planning-prices/USD/storage.json')['items']
 other=[r for r in catalogs if r.get('skuName')=='Hot LRS' and r.get('productName')=='General Block Blob v2' and r.get('meterName')=='All Other Operations']
 if len(other)!=1 or other[0]['unitOfMeasure']!='10K':raise ValueError('Missing HEAD/other-operation price evidence')
 prices=plan['prices']['USD']['records'];request_rates={'GetBlob':prices['blob_read']['retailPrice']/10000,'GetBlobProperties':other[0]['retailPrice']/10000,
  'ListBlobs':prices['blob_list']['retailPrice']/10000,**{n:prices['blob_write']['retailPrice']/10000 for n in ('PutBlob','PutBlock','PutBlockList')}}
 families=[('functions',[('functions-scaling-32-01',True)],[('functions-blob-32-02',True,False)]),
  ('vm',[('vm-scaling-16-01',False)],[('vm-blob-16-01',False,True),('vm-blob-unfinished-01',False,False)]),
  ('vertical16',[('vertical16-small-01',False),('vertical16-aggregate-01',False)],[('vertical16-small-blob-01',False,False),('vertical16-aggregate-blob-01',False,True),('counter-transport-check-02',False,False),('vertical16-aggregate-blob-remaining-01',False,True),('vertical16-q12-process-counter-01',False,False)]),
  ('vertical32',[('vertical32-aggregate-01',False)],[('vertical32-aggregate-blob-01',False,False)])]
 for family,performance,diagnostics in families:
  groups={};counts={}
  for runid,native in performance:
   data,files=campaign(root,runid,native);sources+=files
   if set(groups)&set(data):raise ValueError('Duplicate primary cells')
   groups.update(data)
  for runid,native,partial in diagnostics:
   data,files=campaign(root,runid,native,partial);sources+=files
   if set(counts)&set(data):raise ValueError('Duplicate request diagnostic cells')
   counts.update(diagnostic(data))
  if set(groups)!=set(counts):raise ValueError('Request diagnostics do not cover '+family)
  for k,observations in groups.items():
   if len(observations)!=3:raise ValueError('Primary cells require three valid observations')
   query,mode,workers,profile=k;seconds=mean(r['client_s'] for r in observations);warm=[r['client_s'] for r in observations if r['warm']]
   row={'platform':family,'query':query,'mode':mode,'workers':workers,'profile':profile,'observations':3,
    'mean_s':seconds,'min_s':min(r['client_s'] for r in observations),'max_s':max(r['client_s'] for r in observations),'median_s':median(r['client_s'] for r in observations),'warm_or_steady_n':len(warm),
    'warm_or_steady_mean_s':mean(warm) if warm else None,'diagnostic_blob':counts[k]}
   blob=sum(n*request_rates[name] for name,n in counts[k]['operations'].items())
   row['diagnostic_blob_usd_per_query']=blob
   if family=='functions':
    c=costs.get((query,mode,workers))
    if c is None:
     if not allow_partial:raise ValueError('Missing Function billing cell')
     row.update(backend_usd_per_query=None,gb_seconds_per_query=None,billing_status='unconfirmed',cost_scope='Native billing incomplete; unknown cost, not zero',container_memory_mib_per_worker=4096,threads_per_worker=2,duckdb_memory_mb_per_worker=1536)
    else:row.update(backend_usd_per_query=c['function_usd_per_query'],gb_seconds_per_query=c['gb_seconds_per_query'],
     billing_cohort_mean_s=c['mean_client_s'],billing_cohort_temperature_counts=c.get('cohort_temperature_counts'),billing_cohort_phase=c.get('cohort_phase','original'),cost_scope='Separate native-meter cohort, plus separate Blob diagnostic; not a measured primary-run total',
     container_memory_mib_per_worker=4096,threads_per_worker=2,duckdb_memory_mb_per_worker=1536)
   else:
    if family=='vm':
     allocated=workers if mode=='parallel' else 1;rate=plan['prices']['USD']['vm_hourly']['Standard_D2s_v5']*allocated
     row.update(allocated_query_vcpus=allocated*2,threads_per_worker=2,container_memory_mib_per_worker=3008,duckdb_memory_mb_per_worker=1536,
      retained_pool_query_window_usd=16*plan['prices']['USD']['vm_hourly']['Standard_D2s_v5']*seconds/3600)
    else:
     cpus=int(family.removeprefix('vertical'));p=next(x for x in plan['profiles'][family] if x['name']==profile);rate=plan['prices']['USD']['vm_hourly']['Standard_D'+str(cpus)+'s_v5']
     row.update(allocated_query_vcpus=cpus,threads_per_worker=p['threads'],container_memory_mib_per_worker=p['container_memory_mib'],duckdb_memory_mb_per_worker=p['duckdb_memory_mb'])
    row.update(backend_hourly_usd=rate,backend_usd_per_query=rate*seconds/3600,cost_scope='Prorated busy-window allocation model: compute, OS disk, scratch disk and IPv4; no launch/billing-minimum model')
   row['modeled_backend_plus_blob_usd']=row['backend_usd_per_query']+blob if row['backend_usd_per_query'] is not None else None;rows.append(row)
 if len(rows)!=69:raise ValueError('Expected exactly 69 final configurations')
 for row in rows:
  candidates=[r for r in rows if r['platform']==row['platform'] and r['query']==row['query'] and r['mode']=='single']
  target_profile=('small-memory-t2' if row['profile']=='small-memory-t2' else 'aggregate-eight-t2') if row['platform'].startswith('vertical') else 'native-2-thread'
  baseline=next(r for r in candidates if r['profile']==target_profile)
  row.update(speedup_vs_baseline=baseline['mean_s']/row['mean_s'],relative_modeled_subtotal=row['modeled_backend_plus_blob_usd']/baseline['modeled_backend_plus_blob_usd'] if row['modeled_backend_plus_blob_usd'] is not None and baseline['modeled_backend_plus_blob_usd'] is not None else None)
  row['speedup_per_relative_subtotal']=row['speedup_vs_baseline']/row['relative_modeled_subtotal'] if row['relative_modeled_subtotal'] is not None else None
 aws_path=ROOT/'results/sql-parallel-aws-costs/complete-sf10/complete-cost-report.json';aws=read(aws_path)['rows'];sources.append(aws_path)
 mapping={'functions':'lambda','vm':'ec2','vertical16':'ec2-vertical-16','vertical32':'ec2-vertical-32'}
 comparison=[]
 for row in rows:
  matching=[r for r in aws if r['platform']==mapping[row['platform']] and (r['query'],r['mode'],r['workers'],r['profile'])==(row['query'],row['mode'],row['workers'],row['profile'])]
  if len(matching)!=1:raise ValueError('AWS counterpart missing')
  a=matching[0];comparison.append({'platform':row['platform'],'query':row['query'],'mode':row['mode'],'workers':row['workers'],'profile':row['profile'],
   'azure_mean_s':row['mean_s'],'aws_mean_s':a['mean_s'],'aws_over_azure_latency':a['mean_s']/row['mean_s'],
   'azure_modeled_subtotal_usd':row['modeled_backend_plus_blob_usd'],'aws_modeled_subtotal_usd':a['modeled_backend_plus_s3_usd']})
 missing=[{'platform':'vm','query':q,'workers':32,'azure_state':'not measured: approved public-IP limit','aws_mean_s':next(r['mean_s'] for r in aws if r['platform']=='ec2' and r['query']==q and r['mode']=='parallel' and r['workers']==32)} for q in ('q6','q1','q12')]
 periodic=[]
 for row in rows:
  for interval in (10,60,300):
   backend=row['backend_usd_per_query'] if row['platform']=='functions' else row['backend_hourly_usd']*interval/3600
   periodic.append({k:row[k] for k in ('platform','query','mode','workers','profile')}|{'interval_s':interval,'modeled_backend_plus_blob_usd':backend+row['diagnostic_blob_usd_per_query'] if backend is not None else None,'shared_driver_usd_separate':plan['prices']['USD']['vm_hourly']['Standard_D2s_v5']*interval/3600})
 notes=['Three observations per primary cell; these means do not establish a statistically optimal configuration.',
  'Azure Functions: 4096 MB; AWS: 3008 MiB. CPU capacity is not claimed equal.',
  'Approved regenerated SF10 Parquet object bytes/layout differ from AWS; frozen answers match. Cloud storage paths/transports differ.',
  'Azure small VM containers preserve AWS 3008 MiB; each Azure VM has separate 32-GiB OS and 30-GiB scratch disks. Hardware and memory outside containers differ.',
  'Blob counts are separate diagnostic observations. First 15 VM diagnostic cells validated before a later HTTP500; only the three unfinished cells were re-observed. Three valid larger-VM diagnostic cells were retained before a later transport failure; only its missing cells were completed. The counter exhausted file descriptors; missing cells use a bounded helper-process counter. Earlier valid request observations retain their original counter. Failed campaigns and the excluded faulty instrumentation probe are preserved.',
  'One Function diagnostic invocation failed before SQL due to the counter ZIP read permission; the permission-only correction and failed execution are preserved and included in the billing baseline.',
  'Function costs come from a separate three-observation native-meter cohort. Warm-only costs are not inferred from aggregate native usage.',
  'Periodic arrival rows are models using always-on selected VM capacity and billing-cohort Function charges; they are not new sparse measurements and do not model arrival-dependent cold starts.',
  'VM query-window models prorate already provisioned capacity and omit idle uptime unless explicitly modeled. The retained 16-VM pool and shared driver must not be treated as free.',
  'Speedup per relative subtotal is a latency/cost tradeoff score, not a percentage saving.',
  'Gross saved USD list rates; no free tier, credits, discounts or taxes. Query subtotals exclude setup/control/report storage requests, retained-input/intermediate storage, network transfer, logs, authentication, coordinator and complete campaign uptime. Not a total invoice.',
  'Physical VM scaling stops at 16; Functions and larger-VM threads still reach 32. AWS 32-VM cells are unmeasured on Azure.']
 if evidence.get('phases',1)>1:notes.insert(0,'Native Function costs combine 13 original cells and eight cells from a new billing-only deployment with the identical frozen Function package and input object bytes; each row records its cohort phase. Primary latency observations were not rerun.')
 if not evidence['all_aligned']:notes.insert(0,'INCOMPLETE BILLING: only '+str(len(costs))+'/21 Function configurations have reconciled native usage; missing costs and tradeoff scores are unknown. All 207 primary latencies and 69 Blob request diagnostics are complete. Cleanup is verified separately.')
 output=Path(output);output.mkdir(parents=True,exist_ok=True)
 report={'scope':'Measured primary latencies and separately evidenced, modeled query cost subtotals','rows':rows,'periodic_models':periodic,'aws_comparison':comparison,'unmeasured':missing,
  'counter_package_revision':plan.get('diagnostic_counter_revision'),'primary_package_sha256':plan.get('primary_package_sha256',plan['package_sha256']),'billing_package_sha256':plan['package_sha256'],
  'shared_driver_hourly_usd':plan['prices']['USD']['vm_hourly']['Standard_D2s_v5'],'notes':notes,
  'sources':[{'path':str(p),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in dict.fromkeys(sources)]}
 stem='complete-cost-report' if evidence['all_aligned'] else 'partial-cost-report'
 report['billing_complete']=evidence['all_aligned']
 save(output/(stem+'.json'),report)
 with (output/(stem+'.csv')).open('w',newline='') as stream:
  fields=list(dict.fromkeys(k for row in rows for k in row));writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
  writer.writerows({k:json.dumps(v,sort_keys=True) if isinstance(v,(dict,list)) else v for k,v in row.items()} for row in rows)
 with (output/'aws-comparison.csv').open('w',newline='') as stream:
  writer=csv.DictWriter(stream,fieldnames=list(comparison[0]));writer.writeheader();writer.writerows(comparison)
 number=lambda value,digits:format(value,'.'+str(digits)+'f') if value is not None else 'unknown'
 lines=['# Azure SF10 comparison','',report['scope'],'',*(['**Billing incomplete: 13/21 Function cost cells reconciled; eight costs remain unknown. All 207 primary observations and 69 Blob diagnostics validated.**',''] if not evidence['all_aligned'] else []),'| System | Query | Mode | Workers / threads | Mean s | Speedup | Backend USD | Blob USD | Modeled subtotal USD | Relative subtotal | Speedup / relative subtotal |','|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
 for r in rows:lines.append(f"| {r['platform']} | {r['query']} | {r['mode']} | {r['workers'] if r['platform'] in ('vm','functions') else r['threads_per_worker']} | {r['mean_s']:.3f} | {r['speedup_vs_baseline']:.2f} | {number(r['backend_usd_per_query'],7)} | {r['diagnostic_blob_usd_per_query']:.7f} | {number(r['modeled_backend_plus_blob_usd'],7)} | {number(r['relative_modeled_subtotal'],2)} | {number(r['speedup_per_relative_subtotal'],2)} |")
 lines+=['','## Warm/steady latency subsets','','These exclude process cold/first-use observations; they do not establish identical data-cache state. No warm-only native cost is inferred.','','| System | Query | Mode | Workers / profile | n | Mean s |','|---|---|---|---|---:|---:|']
 for r in rows:
  value=f"{r['warm_or_steady_mean_s']:.3f}" if r['warm_or_steady_mean_s'] is not None else 'n/a'
  lines.append(f"| {r['platform']} | {r['query']} | {r['mode']} | {r['workers']} / {r['profile']} | {r['warm_or_steady_n']} | {value} |")
 lines+=['','## Scope','']+['- '+n for n in notes]
 (output/(stem+'.md')).write_text('\n'.join(lines)+'\n')
 print('Saved:',output/(stem+'.json'),output/(stem+'.md'))

def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--output-dir',type=Path,required=True);a.add_argument('--allow-partial',action='store_true');x=a.parse_args();generate(x.state_dir,x.output_dir,x.allow_partial)
if __name__=='__main__':main()

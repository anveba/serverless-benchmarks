"""Prepare a new, bounded billing-only phase from preserved incomplete evidence."""
import argparse,copy,hashlib,json,shutil,uuid
from pathlib import Path
from evaluation.sql.parallel_azure_plan import save,canonical


def prepare(source,destination):
 source=Path(source).resolve();destination=Path(destination)
 if (destination/'plan.json').exists():raise ValueError('Recovery plan exists; inspect it, never overwrite')
 old=json.loads((source/'plan.json').read_text())
 cleanup=json.loads((source/'cleanup-verification.json').read_text())
 if cleanup.get('all_checked_experiment_resources_removed') is not True:raise ValueError('Verify old cleanup before a new phase')
 report=json.loads((source/'reports/partial-cost-report.json').read_text())
 cells=[{k:r[k] for k in ('query','mode','workers')} for r in report['rows'] if r['platform']=='functions' and r['backend_usd_per_query'] is None]
 if len(cells)!=8:raise ValueError('Expected the eight explicitly missing billing cells')
 runs=json.loads((source/'jobs/functions-scaling-32-01/collected/output/sql-parallel/runs.json').read_text())
 tasks=json.loads((source/'jobs/functions-scaling-32-01/collected/output/sql-parallel/tasks.json').read_text())
 ids={r['run_id'] for r in runs if any(all(r[k]==c[k] for k in c) for c in cells)}
 count=sum(t['run_id'] in ids for t in tasks)
 if count!=597:raise ValueError('Recovery native-task budget differs from preserved plan')
 plan=copy.deepcopy(old);owner=uuid.uuid4().hex
 plan.update(owner=owner,resource_group='sebs-parallel-'+owner[:12],code_account='sebspc'+owner[:18],data_account='sebspd'+owner[:18],function_name='sebs-parallel-'+owner[:12])
 plan['input']['bucket']['bucket']='sebs-benchmarks-'+owner[:12];plan['input_identity']=canonical(plan['input'])
 for row in plan['input_objects']:
  path=Path(row['local_path'])
  if hashlib.sha256(path.read_bytes()).hexdigest()!=row['sha256']:raise ValueError('Frozen local input changed')
 if hashlib.sha256(Path(plan['archive']).read_bytes()).hexdigest()!=plan['package_sha256']:raise ValueError('Frozen package changed')
 plan['resource_count_limits']={'query_vms':0,'driver_vms':1,'function_apps':1,'storage_accounts':2}
 plan['billing_recovery']={'source':str(source),'source_plan_sha256':hashlib.sha256((source/'plan.json').read_bytes()).hexdigest(),'cells':cells,'native_task_limit':count,'function_timeout_s':300,'observations_per_cell':3,'phase_ceiling_usd':25,'primary_queries_to_repeat':0}
 destination.mkdir(parents=True,exist_ok=True);save(destination/'plan.json',plan)
 target=destination/'build-sdk-01/image.json';target.parent.mkdir();shutil.copyfile(source/'build-sdk-01/image.json',target)
 save(source/'billing-recovery-location.json',{'directory':str(destination.resolve()),'resource_group':plan['resource_group'],'state':'prepared_not_launched'})
 print('Recovery resource group:',plan['resource_group']);print('Eight billing cells; 597 native tasks; one driver; no query-worker VMs.')
 return plan


def merge(source,recovery):
 source=Path(source);recovery=Path(recovery)
 plan=json.loads((recovery/'plan.json').read_text());expected=plan['billing_recovery']
 if Path(expected['source']).resolve()!=source.resolve():raise ValueError('Recovery source differs')
 if hashlib.sha256((source/'plan.json').read_bytes()).hexdigest()!=expected['source_plan_sha256']:raise ValueError('Original plan changed')
 from evaluation.sql.parallel_azure_meters import extract
 recovered=extract(plan,recovery,'functions-costs-32-01')
 old=json.loads((source/'latest-function-costs.json').read_text())
 path=Path(old['directory'])/'function-costs.json';original=json.loads(path.read_text())['rows']
 if len(original)!=13 or len(recovered)!=8:raise ValueError('Expected 13 original and eight recovered cost cells')
 key=lambda r:(r['query'],r['mode'],r['workers'])
 if {key(r) for r in original}&{key(r) for r in recovered}:raise ValueError('Duplicate billing cell across phases')
 if {key(r) for r in recovered}!={key(r) for r in expected['cells']}:raise ValueError('Recovery cost coverage differs')
 from datetime import datetime,timezone
 out=source/'cost-evidence'/(datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')+'-recovered')
 rows=[dict(r,cohort_phase='original') for r in original]+[dict(r,cohort_phase='billing-recovery') for r in recovered]
 save(out/'function-costs.json',{'rows':rows,'scope':'21 native-meter cells across two separate billing cohorts, 13 original plus eight recovery. Performance campaign and Blob diagnostics are separate; not an invoice.',
     'sources':[{'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()},{'path':str(recovery/'plan.json'),'sha256':hashlib.sha256((recovery/'plan.json').read_bytes()).hexdigest()}]})
 save(source/'latest-function-costs.json',{'directory':str(out),'all_aligned':True,'aligned_configurations':21,'expected_configurations':21,'phases':2})
 print('Merged 21 reconciled Function cost cells across two preserved cohorts.')
 return rows


def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('--source',type=Path,required=True);a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--finalize',action='store_true');x=a.parse_args()
 (merge if x.finalize else prepare)(x.source,x.state_dir)
if __name__=='__main__':main()

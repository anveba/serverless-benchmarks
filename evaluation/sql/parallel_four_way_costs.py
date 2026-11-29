"""Offline cost coverage for every measured single/distributed EC2/Lambda configuration.

Shows explicitly scoped models; unknown request/storage costs are never zero-filled.
"""
import argparse
import json
from pathlib import Path
from statistics import mean

from evaluation.sql.parallel_cost_report import read, digest, positive, report as lambda_report
from evaluation.sql.parallel_comparison_report import allocation_rates, object_identity, periodic_cost
from evaluation.sql.parallel_ec2_cluster import template, canonical_sha
from evaluation.sql.parallel_s3_report import generate as s3_report, request_counts


def allocation_cost(hourly, workers, seconds):
    if not positive(hourly) or type(workers) is not int or workers<1 or not positive(seconds):
        raise ValueError('Expected positive allocation, worker count and duration')
    return hourly*workers*seconds/3600


def subtotal(backend, requests):
    return None if requests is None else backend+requests


def ec2_rows(directory, run_id):
    root=Path(directory)/'runs'/run_id
    settings=read(root/'settings.json');folder=root/'collected'
    state,runs,tasks=[read(folder/name) for name in ['status.json','runs.json','tasks.json']]
    if (state['state']!='complete' or state['valid']!=state['total'] or len(runs)!=state['total']
            or any(r.get('valid') is not True or not positive(r.get('client_s')) for r in runs)
            or not tasks or any(t.get('failure') is not False for t in tasks)):
        raise ValueError('Expected a fully valid EC2 study')
    ids=[r['run_id'] for r in runs]
    keys=[(t['run_id'],t['stage'],t['task']) for t in tasks]
    if (len(set(ids))!=len(ids) or len(set(keys))!=len(keys)
            or any(t['run_id'] not in ids for t in tasks)):
        raise ValueError('Duplicate/unattributed EC2 task evidence')
    groups={}
    for r in runs:groups.setdefault((r['query'],r['mode'],r['workers']),[]).append(r)
    rows=[]
    for (query,mode,workers),samples in groups.items():
        rows.append({'platform':'ec2','query':query,'mode':mode,'workers':workers,
                     'observations':len(samples),'mean_s':mean(r['client_s'] for r in samples)})
    return rows,state,settings,[root/'settings.json',folder/'status.json',folder/'runs.json',folder/'tasks.json']


def merge_request_costs(reports):
    """Weight repeated controls by observations; preserve missing configurations."""
    groups={}
    for report in reports:
        for row in report['diagnostic_rows']:
            key=(row['query'],row['mode'],row['workers'])
            n=row['diagnostic_n'];cost=row['s3_requests_usd']
            if type(n) is not int or n<1 or not positive(cost):
                raise ValueError('Invalid S3 diagnostic observations/cost')
            groups.setdefault(key,[]).append((n,cost))
    return {key:sum(n*c for n,c in samples)/sum(n for n,c in samples)
            for key,samples in groups.items()}


def ec2_stage_request_costs(directory,plan,rates):
    """Reconcile measured requests, completed objects and final answers per plan."""
    from evaluation.sql.parallel_ec2_replay_worker import rows_match
    directory=Path(directory)
    state,settings,runs,tasks=[read(directory/name) for name in
                              ('status.json','settings.json','runs.json','tasks.json')]
    selected=settings['workers']
    if (not selected or len(set(selected))!=len(selected)
            or any(type(w) is not int or w not in plan['worker_counts'] for w in selected)):
        raise ValueError('Unexpected EC2 diagnostic worker selection')
    expected={(q,w) for q in ('q6','q1','q12') for w in selected}
    if (state['state']!='complete' or state['valid']!=len(expected) or state['total']!=len(expected)
            or state['completed']!=len(expected) or len(runs)!=len(expected)
            or not settings['profile'] or not settings['s3_accounting']
            or settings['package_sha256']!=plan['package_sha256'] or settings['input']!=plan['input']
            or settings['allocation']!=plan['allocation'] or settings['owner']!=plan['owner']
            or object_identity(settings['input_objects'])!=object_identity(plan['input_objects'])):
        raise ValueError('EC2 stage diagnostic is incomplete or differs from frozen performance inputs/allocation')
    before,after=[read(directory/name) for name in ('environment-before.json','environment-after.json')]
    if (len(before)!=plan['max_workers'] or len(after)!=plan['max_workers']
            or [r['worker'] for r in before]!=list(range(1,plan['max_workers']+1))
            or [r['worker'] for r in after]!=[r['worker'] for r in before]):
        raise ValueError('EC2 diagnostic environment worker coverage differs')
    for first,last in zip(before,after):
        if (first['state']!='complete' or last['state']!='complete'
                or first['health_before']['benchmark_queries_submitted']!=last['health_after']['benchmark_queries_submitted']
                or first['health_before']['package_sha256']!=plan['package_sha256']
                or last['health_after']['package_sha256']!=plan['package_sha256']):
            raise ValueError('Concurrent activity or changed worker environment')
    ids=[r['run_id'] for r in runs]
    if (len(set(ids))!=len(ids) or {(r['query'],r['workers']) for r in runs}!=expected
            or len(set(t['task_id'] for t in tasks))!=len(tasks)
            or any(t['run_id'] not in ids for t in tasks)):
        raise ValueError('Duplicate or unattributed EC2 diagnostic evidence')
    costs={};evidence=[]
    for run in runs:
        query,workers=run['query'],run['workers']
        selected=[t for t in tasks if t['run_id']==run['run_id']]
        nline=min(workers,len(plan['input']['tables']['lineitem']))
        required=nline+1 if query!='q12' else nline+min(workers,len(plan['input']['tables']['orders']))+workers+1
        if run['mode']!='parallel' or run['valid'] is not True or len(selected)!=required:
            raise ValueError('Incomplete EC2 diagnostic stage coverage')
        totals={key:0 for key in ('get','head','put','completed_uploads')}
        finals=[]
        for task in selected:
            receipt=task['receipt'];response=task['response']
            if (receipt['state']!='complete' or receipt['response']!=response
                    or receipt['worker']!=task['worker'] or not 1<=task['worker']<=workers
                    or receipt['cpu_max']!='200000 100000'
                    or receipt['memory_max']!=str(settings['allocation']['memory']*1024*1024)
                    or receipt['health_before']['benchmark_queries_submitted']!=receipt['health_after']['benchmark_queries_submitted']):
                raise ValueError('EC2 diagnostic task allocation/receipt differs')
            counts=request_counts(response['measurement'],include_completed=True)
            result=response['result']
            if counts['completed_uploads']!=int('key' in result)+sum(len(v) for v in result.get('partitions',{}).values()):
                raise ValueError('Completed intermediate objects differ from uploads')
            if counts!=task['counts']:raise ValueError('Saved EC2 request counters disagree')
            for key,value in counts.items():totals[key]+=value
            if 'rows' in result:finals.append(result['rows'])
        if totals!=run['counts'] or len(finals)!=1 or not rows_match(finals[0],plan['expected'][query]):
            raise ValueError('EC2 aggregate requests or validated final answer differs')
        cost=(totals['get']+totals['head'])*rates['read']['usd_per_unit']+totals['put']*rates['write']['usd_per_unit']
        costs[(query,'parallel',workers)]=cost
        evidence.append({'query':query,'mode':'parallel','workers':workers,'diagnostic_n':1,**totals,'s3_requests_usd':cost})
    paths=[directory/name for name in ('status.json','settings.json','runs.json','tasks.json',
                                      'environment-before.json','environment-after.json')]
    return costs,{'scope':'Separate profiled EC2 request diagnostic; not historical performance request meters',
                  'diagnostic_rows':evidence,'sources':[{'path':str(p),'sha256':digest(p)} for p in paths]}


def generate(cluster,run_id,lambda_dir,lambda_diag,ec2_diag,prices,additional_lambda_diagnostics=(),ec2_stage_diagnostic=None):
    cluster,lambda_dir,lambda_diag,ec2_diag,prices=map(Path,[cluster,lambda_dir,lambda_diag,ec2_diag,prices])
    plan=read(cluster/'plan.json')
    if canonical_sha(read(cluster/'template.json'))!=canonical_sha(template(plan)):
        raise ValueError('Cluster template differs from frozen allocation plan')
    inventory=read(prices/'inventory.json')
    if inventory['account']!=plan['account'] or inventory['region']!=plan['region']:
        raise ValueError('Allocation inventory account/region differs')
    if (inventory['resources']['server']['instance']['InstanceId']!=plan['server_id']
            or inventory['resources']['driver']['instance']['InstanceId']!=plan['driver_id']):
        raise ValueError('Allocation inventory resource identities differ')
    rates,hourly=allocation_rates(prices,inventory)
    worker_hour=hourly['server']['subtotal']
    # This model prices new workers using the reviewed identical compute/disk/IP allocation.
    for resource in read(cluster/'template.json')['Resources'].values():
        if resource['Type']!='AWS::EC2::Instance':continue
        props=resource['Properties'];ebs=props['BlockDeviceMappings'][0]['Ebs']
        if (props['InstanceType']!=inventory['resources']['server']['instance']['InstanceType']
                or ebs['VolumeType']!='gp3' or ebs['VolumeSize']!=30
                or not props['NetworkInterfaces'][0]['AssociatePublicIpAddress']):
            raise ValueError('New worker allocation differs from modeled type/disk/IP')
    server_volumes=inventory['resources']['server']['volumes']
    if (len(server_volumes)!=1 or server_volumes[0]['Size']!=30 or server_volumes[0]['Iops']!=3000
            or server_volumes[0]['Throughput']!=125):
        raise ValueError('Server disk differs from planned new-worker disk defaults')
    ec2,state,settings,sources=ec2_rows(cluster,run_id)
    if (settings['physical_worker_pool']!=plan['max_workers'] or settings['profile']
            or settings['s3_accounting'] or settings['package_sha256']!=plan['package_sha256']):
        raise ValueError('EC2 performance package/allocation differs')
    ltrace=read(lambda_dir/'trace.json')
    for key in ['bucket','tables','scale_factor','access_mode']:
        if settings['input'][key]!=ltrace['input'][key]:raise ValueError('EC2/Lambda performance input differs')
    for key in ['memory','threads','duckdb-memory-mb']:
        if settings['allocation'][key]!=ltrace['settings'][key]:raise ValueError('Query allocation differs')
    if ltrace['settings']['profile']:raise ValueError('Use profile-off Lambda performance')
    lambdas=lambda_report(prices,[lambda_dir])
    diagnostic_paths=[lambda_diag]+[Path(p) for p in additional_lambda_diagnostics]
    if len({p.resolve() for p in diagnostic_paths})!=len(diagnostic_paths):
        raise ValueError('Duplicate Lambda diagnostic directory')
    s3_reports=[s3_report(p,lambda_dir,prices) for p in diagnostic_paths]
    s3=s3_reports[0]
    if any(r['rates']!=s3['rates'] for r in s3_reports):
        raise ValueError('S3 diagnostic rates differ')
    lambda_reads=merge_request_costs(s3_reports)
    dstate=read(ec2_diag/'status.json');dsettings=read(ec2_diag.parent/'settings.json')
    diagnostic=read(ec2_diag/'records.json')
    if (dstate['state']!='complete' or dstate['valid']!=3 or len(diagnostic)!=3
            or any(r.get('valid') is not True for r in diagnostic)
            or dsettings['package_sha256']!=plan['package_sha256']
            or object_identity(dsettings['input_objects'])!=object_identity(plan['input_objects'])):
        raise ValueError('EC2 request diagnostic is incomplete or differs')
    ec2_reads={}
    for r in diagnostic:
        counts=request_counts(r['response']['measurement']['queries'][r['query']])
        ec2_reads[r['query']]=((counts['get']+counts['head'])*s3['rates']['read']['usd_per_unit']
                               +counts['put']*s3['rates']['write']['usd_per_unit'])
    stage_costs,stage_evidence=({},None) if ec2_stage_diagnostic is None else ec2_stage_request_costs(ec2_stage_diagnostic,plan,s3['rates'])
    rows=[]
    for row in ec2:
        request_cost=(ec2_reads[row['query']] if row['mode']=='single' else
                      stage_costs.get((row['query'],row['mode'],row['workers'])))
        backend=allocation_cost(worker_hour,row['workers'],row['mean_s'])
        rows.append({**row,'backend_usd_per_query':backend,'diagnostic_s3_usd_per_query':request_cost,
            'modeled_backend_plus_s3_usd':subtotal(backend,request_cost),
            'actual_pool_query_window_allocation_usd':allocation_cost(worker_hour,plan['max_workers'],row['mean_s']),
            'cost_scope':'Right-sized busy allocation model; full provisioned pool is priced separately'})
    for r in lambdas['rows']:
        if r['temperature']!='all':continue
        request_cost=lambda_reads.get((r['query'],r['mode'],r['workers']))
        backend=r['lambda_usd_per_query']
        rows.append({'platform':'lambda','query':r['query'],'mode':r['mode'],'workers':r['workers'],
            'observations':r['observations'],'mean_s':r['mean_s'],'backend_usd_per_query':backend,
            'diagnostic_s3_usd_per_query':request_cost,'modeled_backend_plus_s3_usd':subtotal(backend,request_cost),
            'actual_pool_query_window_allocation_usd':None,
            'cost_scope':'Native billed Lambda compute/invocations at saved list rates; diagnostic S3 comes from another campaign'})
    periods=[]
    for row in rows:
        if row['mode']=='parallel' and row['workers']!=8:continue
        for interval in [10,60,300]:
            backend=(periodic_cost(worker_hour*row['workers'],interval,row['mean_s']) if row['platform']=='ec2'
                     else row['backend_usd_per_query'])
            combined=None if backend is None else subtotal(backend,row['diagnostic_s3_usd_per_query'])
            driver=hourly['driver']['subtotal']*interval/3600
            periods.append({'platform':row['platform'],'query':row['query'],'mode':row['mode'],
                'workers':row['workers'],'interval_s':interval,'backend_usd_per_query':backend,
                'diagnostic_s3_usd_per_query':row['diagnostic_s3_usd_per_query'],
                'modeled_backend_plus_s3_usd':combined,'shared_driver_allocation_usd_per_query':driver,
                'model_plus_shared_driver_usd':None if combined is None else combined+driver})
    duration=state['observation_end_unix']-state['observation_begin_unix']
    if not positive(duration):raise ValueError('Invalid observation window')
    window={'seconds':duration,'validated_queries':len(read(cluster/'runs'/run_id/'collected/runs.json')),
            'provisioned_worker_vms':plan['max_workers'],
            'worker_pool_allocation_usd':allocation_cost(worker_hour,plan['max_workers'],duration),
            'driver_allocation_usd':hourly['driver']['subtotal']*duration/3600,
            'scope':'List-rate allocation over the saved run observation window; excludes provisioning and other idle time, requests and storage'}
    window['allocation_total_usd']=window['worker_pool_allocation_usd']+window['driver_allocation_usd']
    sources += [cluster/'plan.json',cluster/'template.json',prices/'inventory.json',ec2_diag/'records.json',
                ec2_diag.parent/'settings.json']+sorted((prices/'pricing').glob('*.json'))
    return {'scope':'All measured four-way performance configurations; explicitly partial cost coverage, not total cost/invoice',
        'rates':rates,'worker_hourly_usd':worker_hour,'driver_hourly_usd':hourly['driver']['subtotal'],
        'rows':rows,'periodic_models':periods,'ec2_observation_allocation':window,
        'sources':[{'path':str(p),'sha256':digest(p)} for p in sources],
        'lambda_evidence':lambdas,'lambda_s3_diagnostic_evidence':s3,
        'additional_lambda_s3_diagnostic_evidence':s3_reports[1:],
        'ec2_stage_s3_diagnostic_evidence':stage_evidence,
        'notes':[
            'All performance observations are included; first-use/cold mixtures and small samples remain. Cross-campaign comparison is preliminary.',
            'EC2 per-query backend column models N right-sized already-running workers busy for query duration; it is not a per-query launch/stop price.',
            'All eight VMs were retained during the real sweep. The full-pool observation allocation includes idle workers and between-query control time.',
            'New-worker compute/disk/IPv4 allocations are taken from the frozen template and priced like the verified server allocation, not live billing meters.',
            'Periodic EC2 costs assume an always-on right-sized pool and serial arrivals. Unsupported arrival rates are not assigned a cost.',
            'Periodic Lambda models reuse the observed charge distribution; actual sparse-arrival cold starts and scaling are not measured.',
            'S3 costs come from separate profiled diagnostics; combined numbers are cross-campaign models, not measured historical totals.',
            ('Distributed-EC2 S3 evidence covers every measured worker count; each configuration has one diagnostic observation.'
             if stage_evidence is not None else 'Distributed-EC2 S3 requests are not measured yet. Any missing request evidence is N/A, not zero.'),
            'Repeated Lambda diagnostic controls are averaged by observation count; all source evidence is retained.',
            'Do not use Lambda S3 counts as measured EC2 counts. Each configuration needs its own request evidence.',
            'Shared driver allocation is separate; retaining the driver adds fixed cost to both alternatives.',
            'S3 storage/retention, network, CloudWatch, authentication and complete campaign uptime remain outside these subtotals.',
            'Rates are saved first-tier on-demand list prices, without free tier, credits, discounts or taxes. Month conversion uses 30 days.',
        ]}


def markdown(data):
    def cost(value):return 'N/A' if value is None else f'{value:.7f}'
    lines=['# Four-way SQL cost comparison','',data['scope'],'',
        f"Worker allocation: ${data['worker_hourly_usd']:.6f}/VM-hour. Shared driver: ${data['driver_hourly_usd']:.6f}/hour.",'',
        '## Every measured configuration — all observations','',
        'EC2 backend values below are right-sized busy-allocation models; Lambda values use native billed compute/invocations.','',
        '| Query | Platform | Mode | Workers | n | Mean s | Backend USD/query | Diagnostic S3 USD | Modeled subtotal USD |',
        '|---|---|---|---:|---:|---:|---:|---:|---:|']
    for r in data['rows']:
        lines.append(f"| {r['query']} | {r['platform']} | {r['mode']} | {r['workers']} | {r['observations']} | {r['mean_s']:.3f} | "
                     f"{cost(r['backend_usd_per_query'])} | {cost(r['diagnostic_s3_usd_per_query'])} | {cost(r['modeled_backend_plus_s3_usd'])} |")
    lines += ['','## Modeled periodic arrivals — single and eight-worker backends','',
        '| Query | Platform | Mode | Workers | Interval s | Backend USD/query | S3 USD | Subtotal USD | Shared driver USD/query |',
        '|---|---|---|---:|---:|---:|---:|---:|---:|']
    for r in data['periodic_models']:
        lines.append(f"| {r['query']} | {r['platform']} | {r['mode']} | {r['workers']} | {r['interval_s']} | "
            f"{cost(r['backend_usd_per_query'])} | {cost(r['diagnostic_s3_usd_per_query'])} | {cost(r['modeled_backend_plus_s3_usd'])} | "
            f"{cost(r['shared_driver_allocation_usd_per_query'])} |")
    w=data['ec2_observation_allocation']
    lines += ['','## EC2 sweep observation window','',
        f"{w['validated_queries']} queries, {w['seconds']:.3f}s, {w['provisioned_worker_vms']} allocated worker VMs.",
        f"Worker-pool allocation: ${w['worker_pool_allocation_usd']:.7f}; driver: ${w['driver_allocation_usd']:.7f}; combined: ${w['allocation_total_usd']:.7f}.",
        w['scope']+'.','','## Scope and missing evidence','']+['- '+n for n in data['notes']]
    return '\n'.join(lines)+'\n'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cluster-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-cluster'))
    p.add_argument('--run-id',default='scaling-01')
    p.add_argument('--lambda-dir',type=Path,default=Path('results/sql-parallel-aws-ec2/native-sebs/runs/sf10-incremental-01/collected/sql-parallel'))
    p.add_argument('--lambda-diagnostic',type=Path,default=Path('results/sql-parallel-aws-s3-01/sql-parallel'))
    p.add_argument('--additional-lambda-diagnostic',type=Path,action='append',default=[])
    p.add_argument('--ec2-stage-diagnostic',type=Path)
    p.add_argument('--ec2-diagnostic',type=Path,default=Path('results/sql-parallel-aws-ec2/ec2-s3/ec2-s3-01/collected'))
    p.add_argument('--prices',type=Path,required=True)
    p.add_argument('--output-dir',type=Path,required=True)
    a=p.parse_args();data=generate(a.cluster_dir,a.run_id,a.lambda_dir,a.lambda_diagnostic,a.ec2_diagnostic,a.prices,a.additional_lambda_diagnostic,a.ec2_stage_diagnostic)
    text=markdown(data);a.output_dir.mkdir(parents=True,exist_ok=True)
    for name,body in [('four-way-cost-report.json',json.dumps(data,indent=2)+'\n'),('four-way-cost-report.md',text)]:
        path=a.output_dir/name;tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(body);tmp.replace(path)
    print(text);print('Saved:',a.output_dir/'four-way-cost-report.json',a.output_dir/'four-way-cost-report.md')


if __name__=='__main__':main()

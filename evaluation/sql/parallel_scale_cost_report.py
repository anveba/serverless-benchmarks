"""Offline 1..32-worker EC2/Lambda comparison with separately measured S3 subtotals."""
import argparse
import json
from pathlib import Path

from evaluation.sql.parallel_cost_report import read,digest
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_scale import extension_template
from evaluation.sql.parallel_comparison_report import periodic_cost
from evaluation.sql.parallel_four_way_costs import generate as original_report,ec2_rows,ec2_stage_request_costs,allocation_cost


def extend_rows(original,new_rows,request_costs,hourly,campaign,pool=32):
    """Keep 1/2/4-worker observations; replace controls with the extension campaign."""
    by_key={}
    for row in original:
        key=(row['platform'],row['query'],row['mode'],row['workers'])
        if key in by_key:raise ValueError('Duplicate baseline configuration')
        by_key[key]={**row,'performance_campaign':'original-ec2' if row['platform']=='ec2' else 'native-lambda'}
    singles={r['query']:r['diagnostic_s3_usd_per_query'] for r in original
             if r['platform']=='ec2' and r['mode']=='single'}
    for row in new_rows:
        key=('ec2',row['query'],row['mode'],row['workers'])
        requests=singles.get(row['query']) if row['mode']=='single' else request_costs.get((row['query'],row['mode'],row['workers']))
        if requests is None:raise ValueError('Missing measured EC2 request evidence')
        backend=allocation_cost(hourly,row['workers'],row['mean_s'])
        by_key[key]={**row,'backend_usd_per_query':backend,'diagnostic_s3_usd_per_query':requests,
                     'modeled_backend_plus_s3_usd':backend+requests,'performance_campaign':campaign,
                     'actual_pool_query_window_allocation_usd':allocation_cost(hourly,pool,row['mean_s']),
                     'cost_scope':'Right-sized busy allocation plus separate diagnostic requests; retained 32-VM pool is priced separately'}
    rows=list(by_key.values())
    for row in rows:
        baseline=by_key[(row['platform'],row['query'],'single',1)]
        row['speedup_vs_single']=baseline['mean_s']/row['mean_s']
        row['relative_backend_plus_requests']=row['modeled_backend_plus_s3_usd']/baseline['modeled_backend_plus_s3_usd']
        row['speedup_per_relative_subtotal']=row['speedup_vs_single']/row['relative_backend_plus_requests']
    order={'q6':0,'q1':1,'q12':2}
    return sorted(rows,key=lambda r:(r['platform'],order[r['query']],r['mode']!='single',r['workers']))


def generate(cluster,scale,run_id,diagnostic,prices):
    cluster,scale,diagnostic,prices=map(Path,(cluster,scale,diagnostic,prices))
    base=original_report(cluster,'scaling-01',
        Path('results/sql-parallel-aws-ec2/native-sebs/runs/sf10-incremental-01/collected/sql-parallel'),
        Path('results/sql-parallel-aws-s3-01/sql-parallel'),
        Path('results/sql-parallel-aws-ec2/ec2-s3/ec2-s3-01/collected'),prices,
        [Path('results/sql-parallel-aws-s3-gaps-01/sql-parallel')],cluster/'s3-diagnostics/s3-counts-01')
    plan=read(scale/'plan.json');parent=read(cluster/'plan.json')
    if (plan['parent_plan_sha256']!=digest(cluster/'plan.json')
            or canonical_sha(read(scale/'template.json'))!=canonical_sha(extension_template(plan))
            or plan['owner']!=parent['owner'] or plan['account']!=parent['account']
            or plan['package_sha256']!=parent['package_sha256'] or plan['allocation']!=parent['allocation']):
        raise ValueError('Extension ownership/template/package/allocation differs')
    new,state,settings,sources=ec2_rows(scale,run_id)
    if (settings['physical_worker_pool']!=32 or settings['tasks_per_vm']!=1 or settings['profile']
            or settings['s3_accounting'] or settings['input']!=parent['input']
            or settings['allocation']!=parent['allocation'] or settings['package_sha256']!=plan['package_sha256']
            or settings['extension_owner']!=plan['extension_owner']):
        raise ValueError('Extension performance settings differ')
    expected={(q,m,w) for q in ('q6','q1','q12') for m,w in [('single',1),('parallel',8),('parallel',16),('parallel',32)]}
    if {(r['query'],r['mode'],r['workers']) for r in new}!=expected or any(r['observations']!=3 for r in new):
        raise ValueError('Expected all 36 extension measurements')
    environment=read(scale/'runs'/run_id/'collected/environment.json')
    tasks=read(scale/'runs'/run_id/'collected/tasks.json')
    if len(settings['nodes'])!=32 or [n['worker'] for n in settings['nodes']]!=list(range(1,33)):
        raise ValueError('Expected 32 distinct physical worker nodes')
    if len(set(n['instance_id'] for n in settings['nodes']))!=32 or len(set(n['ip'] for n in settings['nodes']))!=32:
        raise ValueError('Repeated physical worker node')
    for node in settings['nodes']:
        index=str(node['worker'])
        for moment in ('before','after'):
            if any(environment[moment][index].get(k)!=v for k,v in node['health'].items()):
                raise ValueError('Worker environment identity changed')
        calls=sum(t['worker']==node['worker'] for t in tasks)
        if environment['after'][index]['benchmark_queries_submitted']-environment['before'][index]['benchmark_queries_submitted']!=calls:
            raise ValueError('Worker task counters do not reconcile')
    s3_rates=base['lambda_s3_diagnostic_evidence']['rates']
    extra_costs,evidence=ec2_stage_request_costs(diagnostic,plan,s3_rates)
    old_costs={(r['query'],r['mode'],r['workers']):r['diagnostic_s3_usd_per_query']
               for r in base['rows'] if r['platform']=='ec2' and r['mode']=='parallel'}
    costs={**old_costs,**extra_costs}
    rows=extend_rows(base['rows'],new,costs,base['worker_hourly_usd'],run_id)
    models=[]
    for row in rows:
        for interval in (10,60,300):
            backend=(periodic_cost(base['worker_hourly_usd']*row['workers'],interval,row['mean_s'])
                     if row['platform']=='ec2' else row['backend_usd_per_query'])
            models.append({'platform':row['platform'],'query':row['query'],'mode':row['mode'],'workers':row['workers'],
                'interval_s':interval,'backend_usd_per_query':backend,
                'modeled_backend_plus_s3_usd':None if backend is None else backend+row['diagnostic_s3_usd_per_query'],
                'shared_driver_usd_per_query':base['driver_hourly_usd']*interval/3600})
    seconds=state['observation_end_unix']-state['observation_begin_unix']
    window={'seconds':seconds,'validated_queries':state['valid'],'provisioned_worker_vms':32,
            'worker_pool_allocation_usd':allocation_cost(base['worker_hourly_usd'],32,seconds),
            'driver_allocation_usd':allocation_cost(base['driver_hourly_usd'],1,seconds)}
    window['allocation_total_usd']=window['worker_pool_allocation_usd']+window['driver_allocation_usd']
    sources += [scale/'plan.json',scale/'template.json',scale/'runs'/run_id/'collected/environment.json']
    return {'scope':'All measured worker counts through 32; backend plus diagnostic S3 request models, not total cost/invoice',
            'rows':rows,'periodic_models':models,'worker_hourly_usd':base['worker_hourly_usd'],
            'driver_hourly_usd':base['driver_hourly_usd'],'extension_observation_allocation':window,
            'original_evidence':base,'extension_s3_evidence':evidence,
            'sources':[{'path':str(p),'sha256':digest(p)} for p in sources],
            'notes':[
                'Single-EC2 and eight-worker controls use the new campaign; 1/2/4 distributed-EC2 observations retain the original campaign.',
                'Lambda observations come from the existing native SeBS campaign. Three performance observations per configuration; cross-campaign comparisons remain exploratory.',
                'All observations include recorded first-use/cold mixtures; EC2 first service use is not equivalent to Lambda cold start.',
                'EC2 subtotals allocate N already-running VMs for the query duration. All 32 VMs stayed allocated during the extension; full-pool window cost is separate.',
                'New VM compute, 30-GiB gp3 and public IPv4 rates use saved list prices for the identical frozen allocation, not live billing meters.',
                'S3 counts come from separate profiled diagnostics: one observation per distributed configuration; they are not historical performance request meters.',
                'Recovered diagnostic receipts reuse prior executions. Read-only status/receipt retries are control traffic outside native query accounting.',
                'Periodic EC2 models assume always-on right-sized pools and serial arrivals; intervals shorter than observed mean service time are unsupported.',
                'Periodic Lambda models reuse observed charges; sparse-arrival cold starts are not newly measured.',
                'Shared driver costs are separate and apply to both alternatives when retained.',
                'Excludes storage retention, network transfer, CloudWatch, authentication, provisioning time and other idle periods. No free tier, credits, discounts or taxes.',
                'Speedup per relative subtotal is a latency-cost tradeoff score, not a percentage saving.',
            ]}


def markdown(data):
    lines=['# SQL scaling and cost comparison through 32 workers','',data['scope'],'',
           '| Platform | Query | Mode | Workers | n | Mean s | Backend USD | S3 USD | Subtotal USD | Speedup | Speedup / relative subtotal | Campaign |',
           '|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|']
    for r in data['rows']:
        lines.append(f"| {r['platform']} | {r['query']} | {r['mode']} | {r['workers']} | {r['observations']} | {r['mean_s']:.3f} | "
                     f"{r['backend_usd_per_query']:.7f} | {r['diagnostic_s3_usd_per_query']:.7f} | {r['modeled_backend_plus_s3_usd']:.7f} | "
                     f"{r['speedup_vs_single']:.2f} | {r['speedup_per_relative_subtotal']:.2f} | {r['performance_campaign']} |")
    lines += ['','## Modeled arrivals once per minute','',
              '| Platform | Query | Mode | Workers | Backend + requests USD/query | Shared driver USD/query |',
              '|---|---|---|---:|---:|---:|']
    for r in data['periodic_models']:
        if r['interval_s']!=60:continue
        value=r['modeled_backend_plus_s3_usd'];formatted='N/A' if value is None else f'{value:.7f}'
        lines.append(f"| {r['platform']} | {r['query']} | {r['mode']} | {r['workers']} | {formatted} | {r['shared_driver_usd_per_query']:.7f} |")
    window=data['extension_observation_allocation']
    lines += ['','## Extension performance observation window','',
              f"{window['validated_queries']} validated queries across {window['seconds']:.3f}s; 32 allocated worker VMs.",
              f"Worker pool: ${window['worker_pool_allocation_usd']:.7f}; driver: ${window['driver_allocation_usd']:.7f}; combined allocation: ${window['allocation_total_usd']:.7f}.",
              'This observation window excludes provisioning, S3 diagnostics and other idle periods.','','## Scope','']
    lines += ['- '+note for note in data['notes']]
    return '\n'.join(lines)+'\n'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--cluster-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-cluster'))
    p.add_argument('--scale-dir',type=Path,default=Path('results/sql-parallel-aws-ec2-scale'))
    p.add_argument('--run-id',default='scaling-32-01')
    p.add_argument('--diagnostic',type=Path,default=Path('results/sql-parallel-aws-ec2-scale/s3-diagnostics/s3-counts-32-01'))
    p.add_argument('--prices',type=Path,default=Path('results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z'))
    p.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-costs/scaling-through-32'))
    a=p.parse_args();data=generate(a.cluster_dir,a.scale_dir,a.run_id,a.diagnostic,a.prices)
    a.output_dir.mkdir(parents=True,exist_ok=True)
    for name,body in [('scaling-cost-report.json',json.dumps(data,indent=2)+'\n'),('scaling-cost-report.md',markdown(data))]:
        path=a.output_dir/name;tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(body);tmp.replace(path)
    print('Configurations:',len(data['rows']),'missing request subtotals:',sum(r['diagnostic_s3_usd_per_query'] is None for r in data['rows']))
    print('Saved:',a.output_dir/'scaling-cost-report.json',a.output_dir/'scaling-cost-report.md')


if __name__=='__main__':main()

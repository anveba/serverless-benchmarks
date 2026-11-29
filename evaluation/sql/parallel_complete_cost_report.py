"""Offline complete SF10 latency/request-cost coverage, including both larger VMs."""
import argparse
import csv
import io
import json
from pathlib import Path
from statistics import mean,median

from evaluation.sql.parallel_cost_report import read,digest,positive
from evaluation.sql.parallel_scale_cost_report import generate as scaling_report
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_vertical_provision import template
from evaluation.sql.parallel_ec2_vertical_s3 import validate_records
from evaluation.sql.parallel_ec2_replay_worker import rows_match
from evaluation.sql.parallel_comparison_report import periodic_cost
from evaluation.sql.postgres_cost_report import rate,MONTH_SECONDS


def price_query(seconds,hourly,counts,rates):
    if not positive(seconds) or not positive(hourly) or counts is None:
        raise ValueError('Positive time/rate and measured request evidence required')
    if any(type(counts.get(k)) is not int or counts[k]<0 for k in ('get','head','put')):
        raise ValueError('Expected nonnegative measured request counts')
    backend=seconds*hourly/3600
    requests=(counts['get']+counts['head'])*rates['read']['usd_per_unit']+counts['put']*rates['write']['usd_per_unit']
    return {'backend_usd_per_query':backend,'diagnostic_s3_usd_per_query':requests,
            'modeled_backend_plus_s3_usd':backend+requests}


def vertical_rows(directory,run_id,diagnostic,rates,base_input,base_package):
    directory,diagnostic=Path(directory),Path(diagnostic)
    plan=read(directory/'plan.json');preflight=read(directory/'preflight.json')
    if (canonical_sha(read(directory/'template.json'))!=canonical_sha(template(plan))
            or digest(directory/'preflight.json')!=plan['preflight_sha256']
            or plan['package_sha256']!=base_package or plan['input']!=base_input):
        raise ValueError('Larger-VM frozen ownership/template/inputs differ')
    pricing=Path(preflight['pricing_evidence'])/'pricing'
    catalogs={key:pricing/(name+'.json') for key,name in [('compute','compute-'+plan['instance_type']),('disk','gp3-storage'),('ipv4','vpc')]}
    for p in catalogs.values():
        if not any(f['Field']=='regionCode' and f['Value']==plan['region'] for f in read(p)['request']['Filters']):
            raise ValueError('Larger-VM prices have the wrong region')
    compute=rate(read(catalogs['compute']),'BoxUsage:'+plan['instance_type'],'Hrs')
    disk=rate(read(catalogs['disk']),'EBS:VolumeUsage.gp3','GB-Mo')
    ip=rate(read(catalogs['ipv4']),'USE1-PublicIPv4:InUseAddress','Hrs')
    hourly=compute['usd_per_unit']+30*disk['usd_per_unit']*3600/MONTH_SECONDS+ip['usd_per_unit']
    if abs(hourly-preflight['hourly_usd']['subtotal'])>1e-12:raise ValueError('Saved hourly allocation does not reconcile')
    dsettings,dstate,records,denv=[read(diagnostic/n) for n in ('settings.json','status.json','records.json','environment.json')]
    if (dsettings['package_sha256']!=plan['package_sha256'] or dsettings['profiles']!=plan['profiles']
            or dsettings['expected']!=plan['expected'] or dsettings['vcpus']!=plan['vcpus']
            or Path(dsettings['source_dir']).resolve()!=directory.resolve()):
        raise ValueError('Larger-VM request diagnostic differs from the performance deployment')
    counted=validate_records(dsettings,dstate,records,denv)
    counts={(r['query'],r['profile']['name']):r for r in counted}
    folder=directory/'runs'/run_id;state=read(folder/'status.json');master=read(folder/'settings.json')
    if (state['state']!='complete' or state['valid']!=45 or state['total']!=45 or state['completed']!=45
            or master['profiles']!=plan['profiles'] or master['package_sha256']!=plan['package_sha256']
            or master['input']!=plan['input'] or master['input_objects']!=plan['input_objects']
            or master['cpu_quota']!=plan['vcpus']):
        raise ValueError('Expected the complete frozen 45-query performance run')
    groups={};sources=[directory/'plan.json',directory/'template.json',directory/'preflight.json',folder/'status.json',folder/'settings.json']+list(catalogs.values())
    for batch in master.get('batches',('small','aggregate')):
        path=folder/batch
        settings,bstate,runs,environment=[read(path/n) for n in ('settings.json','status.json','runs.json','environment.json')]
        if (bstate['state']!='complete' or bstate['valid']!=len(settings['cases']) or len(runs)!=len(settings['cases'])
                or settings['input']!=plan['input'] or settings['package_sha256']!=plan['package_sha256']
                or settings['input_objects']!=plan['input_objects']):raise ValueError('Performance memory batch is incomplete or differs')
        for moment in ('before','after'):
            if any(environment[moment].get(k)!=v for k,v in settings['health'].items()):raise ValueError('Performance environment identity differs')
        if environment['after']['benchmark_queries_submitted']-environment['before']['benchmark_queries_submitted']!=len(runs):
            raise ValueError('Performance query counters differ')
        for index,(r,case) in enumerate(zip(runs,settings['cases'])):
            if (r['index']!=index or any(r[k]!=case[k] for k in ('query','profile','repetition'))
                    or r['failure'] is not False or r['valid'] is not True or type(r['first_request']) is not bool
                    or r['profile'] not in plan['profiles'] or not positive(r['client_s'])
                    or not rows_match(r['response']['result']['queries'][r['query']],plan['expected'][r['query']])):
                raise ValueError('Malformed or invalid performance observation')
            groups.setdefault((r['query'],r['profile']['name']),[]).append(r)
        sources += [path/n for n in ('settings.json','status.json','runs.json','environment.json')]
    if len(groups)!=15 or any(len(v)!=3 for v in groups.values()):raise ValueError('Expected 15 configurations with three observations each')
    rows=[]
    for (query,name),samples in groups.items():
        p=samples[0]['profile'];seconds=mean(r['client_s'] for r in samples);steady=[r for r in samples if not r['first_request']]
        priced=price_query(seconds,hourly,counts[(query,name)],rates)
        rows.append({'platform':'ec2-vertical-'+str(plan['vcpus']),'query':query,'mode':'single','workers':1,'profile':name,
            'observations':3,'mean_s':seconds,'median_s':median(r['client_s'] for r in samples),
            'first_use_runs':3-len(steady),'steady_n':len(steady),
            'steady_mean_s':mean(r['client_s'] for r in steady) if steady else None,
            'allocated_query_vcpus':plan['vcpus'],'threads_per_worker':p['threads'],
            'container_memory_mib_per_worker':p['container_memory_mib'],'duckdb_memory_mb_per_worker':p['duckdb_memory_mb'],
            'backend_hourly_usd':hourly,'performance_campaign':str(folder),'diagnostic_observations':1,**priced})
    sources += [diagnostic/n for n in ('settings.json','status.json','records.json','environment.json')]
    window=state['orchestration_end_unix']-state['orchestration_begin_unix']
    if not positive(window):raise ValueError('Invalid orchestration observation window')
    return rows,{'instance_type':plan['instance_type'],'hourly_allocation_usd':hourly,'rates':{'compute':compute,'disk':disk,'ipv4':ip},
                 'orchestration_seconds':window,'server_window_allocation_usd':hourly*window/3600,
                 'scope':'Recorded controller window includes waits and memory activation; excludes other uptime and invoice adjustments',
                 'sources':[{'path':str(p),'sha256':digest(p)} for p in sources]}


def label(row):
    if row['platform'].startswith('ec2-vertical'):
        return row['platform'].replace('ec2-vertical-','Single EC2 ')+ ' vCPU / '+row['profile']
    return row['platform'].upper()+' / '+('single' if row['mode']=='single' else str(row['workers'])+' workers')


def generate(diagnostic,output=None):
    diagnostic=Path(diagnostic);status=read(diagnostic/'status.json')
    if status['state']!='complete' or status['valid']!=30 or status['total']!=30:raise ValueError('Both larger-VM diagnostics must be complete')
    base=scaling_report(Path('results/sql-parallel-aws-ec2-cluster'),Path('results/sql-parallel-aws-ec2-scale'),
        'scaling-32-01',Path('results/sql-parallel-aws-ec2-scale/s3-diagnostics/s3-counts-32-01'),
        Path('results/sql-parallel-aws-costs/infrastructure/20261128T224806990111Z'))
    original=base['original_evidence'];rates=original['lambda_s3_diagnostic_evidence']['rates']
    input_data=read(Path('results/sql-parallel-aws-ec2-scale/plan.json'))
    rows=[]
    for r in base['rows']:
        rows.append({**r,'profile':'native-2-thread','allocated_query_vcpus':2*r['workers'] if r['platform']=='ec2' else None,
            'threads_per_worker':2,'container_memory_mib_per_worker':3008,'duckdb_memory_mb_per_worker':1536,
            'backend_hourly_usd':base['worker_hourly_usd']*r['workers'] if r['platform']=='ec2' else None})
    evidence={}
    for size,directory,run_id in [(16,Path('results/sql-parallel-aws-ec2-vertical-paid'),'vertical-01'),
                                   (32,Path('results/sql-parallel-aws-ec2-vertical-32'),'vertical-32-01')]:
        new,proof=vertical_rows(directory,run_id,diagnostic/str(size),rates,input_data['input'],input_data['package_sha256'])
        rows.extend(new);evidence[str(size)]=proof
    keys=[(r['platform'],r['query'],r['mode'],r['workers'],r['profile']) for r in rows]
    if len(rows)!=72 or len(set(keys))!=72 or any(r['diagnostic_s3_usd_per_query'] is None for r in rows):
        raise ValueError('Expected 72 distinct configurations with request-cost evidence')
    periods=[]
    for r in rows:
        for interval in (10,60,300):
            backend=(r['backend_usd_per_query'] if r['platform']=='lambda' else periodic_cost(r['backend_hourly_usd'],interval,r['mean_s']))
            periods.append({'setup':label(r),'query':r['query'],'interval_s':interval,
                'modeled_backend_plus_s3_usd':None if backend is None else backend+r['diagnostic_s3_usd_per_query'],
                'shared_driver_allocation_usd':base['driver_hourly_usd']*interval/3600})
    fastest=[]
    for query in ('q6','q1','q12'):
        for platform in ('ec2','lambda','ec2-vertical-16','ec2-vertical-32'):
            eligible=[r for r in rows if r['query']==query and r['platform']==platform]
            fastest.append(min(eligible,key=lambda r:r['mean_s']))
    return {'scope':'72 observed SF10 configurations: gross backend allocation/compute plus separately measured S3 requests; not total cost/invoice',
            'rows':rows,'fastest_observed_rows':fastest,'periodic_models':periods,
            'distributed_evidence':base,'vertical_evidence':evidence,
            'notes':[
                'Each performance configuration has three observations. Fastest means lowest observed mean, not a statistically established optimum.',
                'Performance campaigns are separate. Input data and memory budgets are recorded; data-cache conditions and effective hardware capacity are not proved equal.',
                'All-observation means include recorded first service use/cold mixtures. Larger-VM steady subsets are retained separately; EC2 first use is not Lambda cold start.',
                'EC2 backend subtotals prorate already-running allocations during query duration; they are not per-query launch prices. All retained idle VMs also accrue usage.',
                'S3 charges combine separate profiled diagnostic counts with profile-off performance compute/allocation costs. They are modeled subtotals, not one measured historical bill.',
                'S3 counts are one diagnostic observation per distributed/larger-VM configuration; repeated Lambda single controls are averaged by observation count.',
                'Larger-VM whole queries perform no intermediate S3 uploads, but additional threads can change GET counts. Request counts are measured separately per profile.',
                'For both larger VMs the aggregate memory limits are fixed at 24064 MiB/container and 12288 MB/DuckDB. The 16-vCPU VM also has a small-memory control.',
                'EC2 nominal vCPUs do not establish equal physical-core performance or equal Lambda CPU capacity; Lambda CPU allocation is not assigned an invented vCPU count.',
                'Periodic EC2 costs assume always-on right-sized backends and supported serial arrivals. Lambda reuses observed charges; no new sparse-arrival cold-start measurements.',
                'Shared measurement-driver allocation is shown separately. Production coordination costs are not established by these experiments.',
                'Excludes S3 storage retention, network, logging, authentication, provisioning and unobserved uptime. No free tier, credits, discounts or taxes applied.',
            ]}


def markdown(data):
    lines=['# Complete SF10 SQL latency and cost comparison','',data['scope'],'',
           '## Fastest observed configuration in each family','',
           '| Query | Setup | Mean s | Backend USD/query | S3 USD/query | Modeled subtotal USD/query |',
           '|---|---|---:|---:|---:|---:|']
    for r in data['fastest_observed_rows']:
        lines.append(f"| {r['query']} | {label(r)} | {r['mean_s']:.3f} | {r['backend_usd_per_query']:.7f} | {r['diagnostic_s3_usd_per_query']:.7f} | {r['modeled_backend_plus_s3_usd']:.7f} |")
    lines += ['','## All 72 configurations','',
        '| Query | Setup | n | Mean s | Backend USD/query | S3 USD/query | Modeled subtotal USD/query |',
        '|---|---|---:|---:|---:|---:|---:|']
    for r in data['rows']:
        lines.append(f"| {r['query']} | {label(r)} | {r['observations']} | {r['mean_s']:.3f} | {r['backend_usd_per_query']:.7f} | {r['diagnostic_s3_usd_per_query']:.7f} | {r['modeled_backend_plus_s3_usd']:.7f} |")
    lines += ['','## Modeled arrivals once per minute','',
              '| Query | Setup | Backend + requests USD/query | Shared driver USD/query |','|---|---|---:|---:|']
    for p in data['periodic_models']:
        if p['interval_s']!=60:continue
        value=p['modeled_backend_plus_s3_usd'];cost='N/A' if value is None else f'{value:.7f}'
        lines.append(f"| {p['query']} | {p['setup']} | {cost} | {p['shared_driver_allocation_usd']:.7f} |")
    lines += ['','## Larger-VM orchestration windows','']
    for size,e in data['vertical_evidence'].items():
        lines.append(f"- {size} vCPUs: ${e['hourly_allocation_usd']:.6f}/hour; recorded orchestration window {e['orchestration_seconds']:.3f}s allocates ${e['server_window_allocation_usd']:.7f} to that VM, excluding other uptime and requests.")
    lines += ['','## Scope','']+['- '+n for n in data['notes']]
    return '\n'.join(lines)+'\n'


def csv_text(data):
    fields=['platform','query','mode','workers','profile','observations','mean_s','allocated_query_vcpus','threads_per_worker',
            'container_memory_mib_per_worker','duckdb_memory_mb_per_worker','backend_usd_per_query',
            'diagnostic_s3_usd_per_query','modeled_backend_plus_s3_usd','performance_campaign']
    stream=io.StringIO();writer=csv.DictWriter(stream,fieldnames=fields,extrasaction='ignore');writer.writeheader();writer.writerows(data['rows'])
    return stream.getvalue()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--diagnostic',type=Path,default=Path('results/sql-parallel-aws-ec2-vertical-s3/vertical-s3-01'))
    parser.add_argument('--output-dir',type=Path,default=Path('results/sql-parallel-aws-costs/complete-sf10'))
    args=parser.parse_args();data=generate(args.diagnostic);args.output_dir.mkdir(parents=True,exist_ok=True)
    for name,body in [('complete-cost-report.json',json.dumps(data,indent=2)+'\n'),('complete-cost-report.md',markdown(data)),('complete-cost-report.csv',csv_text(data))]:
        path=args.output_dir/name;tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(body);tmp.replace(path)
    print('Configurations:',len(data['rows']),'missing request subtotals:',sum(r['diagnostic_s3_usd_per_query'] is None for r in data['rows']))
    for row in data['fastest_observed_rows']:print(row['query'],label(row),format(row['mean_s'],'.3f')+'s',format(row['modeled_backend_plus_s3_usd'],'.7f')+' USD/query')
    print('Saved:',args.output_dir/'complete-cost-report.md',args.output_dir/'complete-cost-report.json',args.output_dir/'complete-cost-report.csv')


if __name__=='__main__':main()

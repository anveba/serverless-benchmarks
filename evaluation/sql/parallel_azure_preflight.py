"""Audit the frozen AWS comparison and Azure capacity without deploying or querying.

This is the first checkpoint for an Azure implementation, not a runnable Azure
parallel benchmark. Azure-specific deployment, attachment and meters follow only
after capacity and explicit allocation differences have been resolved.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
PROVIDERS = ('Microsoft.Compute', 'Microsoft.Network', 'Microsoft.Storage',
             'Microsoft.ManagedIdentity', 'Microsoft.Web', 'Microsoft.Insights',
             'Microsoft.OperationalInsights')
CANDIDATES = {'worker': ('Standard_D2s_v5', 2, 8),
              'vertical16': ('Standard_D16s_v5', 16, 64),
              'vertical32': ('Standard_D32s_v5', 32, 128)}
FLEX_MEMORY_MB = (512, 2048, 4096)


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def matrix(rows):
    """Validate all recorded cells, rather than rebuilding a partial matrix."""
    expected = {'lambda': 21, 'ec2': 21, 'ec2-vertical-16': 15, 'ec2-vertical-32': 15}
    if Counter(r['platform'] for r in rows) != expected:
        raise ValueError('Expected the complete 72-configuration AWS comparison')
    keys = [(r['platform'], r['query'], r['mode'], r['workers'], r['profile']) for r in rows]
    if len(set(keys)) != 72 or any(r['observations'] != 3 or r['mean_s'] <= 0 for r in rows):
        raise ValueError('Duplicate, incomplete or invalid reference observations')
    if any(r['query'] not in ('q6', 'q1', 'q12') for r in rows):
        raise ValueError('Unexpected query in the reference matrix')
    for platform in ('lambda', 'ec2'):
        for query in ('q6', 'q1', 'q12'):
            cells = {(r['mode'], r['workers']) for r in rows if r['platform'] == platform and r['query'] == query}
            if cells != {('single', 1)} | {('parallel', w) for w in (1, 2, 4, 8, 16, 32)}:
                raise ValueError('Incomplete worker-count matrix')
    fields = ('platform', 'query', 'mode', 'workers', 'profile', 'observations',
              'allocated_query_vcpus', 'threads_per_worker',
              'container_memory_mib_per_worker', 'duckdb_memory_mb_per_worker')
    return [{k: r.get(k) for k in fields} for r in rows]


def reference(root=ROOT, data_dir=None):
    root = Path(root)
    cost = root/'results/sql-parallel-aws-costs/complete-sf10/complete-cost-report.json'
    report = read(cost)
    cells = matrix(report['rows'])
    sources = {}
    def walk(value):
        if isinstance(value, dict):
            if isinstance(value.get('path'), str) and isinstance(value.get('sha256'), str):
                if value['path'] in sources and sources[value['path']] != value['sha256']:
                    raise ValueError('Conflicting source hashes')
                sources[value['path']] = value['sha256']
            for child in value.values(): walk(child)
        elif isinstance(value, list):
            for child in value: walk(child)
    walk(report)
    if not sources: raise ValueError('Missing original source provenance')
    for name, expected in sources.items():
        path = Path(name) if Path(name).is_absolute() else root/name
        if digest(path) != expected: raise ValueError('Original evidence changed: '+name)
    plan = read(root/'results/sql-parallel-aws-ec2-scale/plan.json')
    archive = root/'cache-sql-parallel-aws/710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
    if digest(archive) != plan['package_sha256']: raise ValueError('Retained AWS ZIP differs')
    source_hashes = {}
    with ZipFile(archive) as package:
        for name in ('function.py', 'queries.py'):
            path = root/'benchmarks/700.analytics/710.sql-query/python'/name
            if package.read('function/'+name) != path.read_bytes():
                raise ValueError('Query/execution source differs from the measured AWS package: '+name)
            source_hashes[name] = digest(path)
    trace_path = root/'results/sql-parallel-aws-ec2/native-sebs/runs/sf10-incremental-01/collected/sql-parallel/trace.json'
    trace = read(trace_path)
    settings = trace['settings']
    expected = {'queries': ['q6', 'q1', 'q12'], 'workers': [1, 2, 4, 8, 16, 32],
                'repetitions': 3, 'memory': 3008, 'threads': 2, 'duckdb-memory-mb': 1536,
                'profile': False, 'access-mode': 'httpfs'}
    if any(settings.get(k) != v for k, v in expected.items()):
        raise ValueError('Final AWS native settings differ from the recorded design')
    if trace['automatic_retries'] is not False or trace['warmup'] is not False or not trace['coordinator_timing'].startswith('v2:'):
        raise ValueError('Reference retry/warmup/coordinator timing differs')
    if len(plan['input_objects']) != 46 or plan['input']['scale_factor'] != 10:
        raise ValueError('Expected the frozen SF10 input manifest')
    # Never generate data here. Matching files still need byte/ETag verification
    # before upload; size agreement alone is not proof of identical data/layout.
    directory = Path(data_dir) if data_dir else Path(tempfile.gettempdir())/'sebs-tpch/sf10/large'
    found = []; missing = []; mismatched = []
    for item in plan['input_objects']:
        filename = directory/item['table']/Path(item['key']).name
        if not filename.is_file(): missing.append(str(filename))
        elif filename.stat().st_size != item['bytes']: mismatched.append(str(filename))
        else: found.append(str(filename))
    return {'configuration_count': 72, 'reference_observations': 216,
            'verified_source_hashes': len(sources), 'cost_report_sha256': digest(cost),
            'native_trace_sha256': digest(trace_path), 'package_sha256': plan['package_sha256'],
            'core_source_sha256': source_hashes,
            'coordinator_source_sha256': digest(root/'sebs/experiments/sql_parallel.py'),
            'settings': settings, 'matrix': cells,
            'input': {'scale_factor': 10, 'objects': 46,
                      'compressed_bytes': sum(r['bytes'] for r in plan['input_objects']),
                      'manifest_sha256': hashlib.sha256(json.dumps(plan['input_objects'],sort_keys=True).encode()).hexdigest(),
                      'local_directory': str(directory), 'size_matching_local_files': len(found),
                      'missing_local_files': missing, 'size_mismatches': mismatched,
                      'byte_identity_verified': False,
                      'note': 'No regeneration/upload. Original values and file layout must be verified before timing.'}}


def capacity(skus, usages, region):
    quota = {r['name']['value'].lower(): {'used': int(r['currentValue']), 'limit': int(r['limit'])} for r in usages}
    candidates = {}
    for role, (name, cpus, memory) in CANDIDATES.items():
        matches = [r for r in skus if r.get('resourceType') == 'virtualMachines' and r['name'] == name]
        if len(matches) != 1:
            candidates[role] = {'name': name, 'available': False, 'reason': 'Exact SKU missing'}
            continue
        sku = matches[0]; caps = {r['name']: r['value'] for r in sku.get('capabilities', [])}
        if int(caps['vCPUs']) != cpus or float(caps['MemoryGB']) != memory or caps.get('CpuArchitectureType','x64').lower() != 'x64':
            raise ValueError('Candidate architecture/vCPU/memory differs: '+name)
        restrictions = sku.get('restrictions', [])
        regional = any(r.get('type') == 'Location' for r in restrictions)
        zones = sorted({z for r in sku.get('locationInfo', []) if r['location'].lower() == region.lower() for z in r.get('zones', [])})
        candidates[role] = {'name': name, 'vcpus': cpus, 'host_memory_gib': memory,
                            'family': sku['family'].lower(), 'available': not regional,
                            'zones': zones, 'restrictions': restrictions,
                            'note': 'Zone restrictions still require exact placement checks; no capacity is reserved.'}
    stages = []
    for name, workers, vertical in [('initial-driver-and-worker',1,0), ('cluster-8',8,0),
                                    ('cluster-16',16,0), ('cluster-32',32,0),
                                    ('single-16-vcpu',0,16), ('single-32-vcpu',0,32)]:
        role = 'worker' if not vertical else 'vertical'+str(vertical)
        needed = 2+2*workers+vertical  # one 2-vCPU coordinator
        family_needs = {}
        for candidate, count in [('worker',1+workers), *(([(role,1)]) if vertical else [])]:
            family = candidates[candidate].get('family')
            if family: family_needs[family] = family_needs.get(family,0)+candidates[candidate]['vcpus']*count
        needs = {'cores': needed, **family_needs}
        checks = [{'name': key, 'needed': value, **quota.get(key,{'used':None,'limit':None}),
                   'headroom': key in quota and quota[key]['used']+value <= quota[key]['limit']} for key,value in needs.items()]
        stages.append({'phase': name, 'new_vcpus_in_phase': needed, 'quotas': checks,
                       'candidate_available': candidates[role]['available'] and candidates['worker']['available'],
                       'quota_headroom': all(r['headroom'] for r in checks),
                       'assumption': 'Earlier measurement VMs are deleted before the next phase; no retained inactive pool.'})
    return {'candidates': candidates, 'phases': stages,
            'all_at_once_new_vcpus': 114, 'staged_peak_new_vcpus': 66,
            'note': 'Existing usage is included in every quota check; deallocation alone is not assumed to free quota.'}


def collect(subscription, region, folder, data_dir=None, control=None, function_memory_mb=None):
    if function_memory_mb is not None and (type(function_memory_mb) is not int or function_memory_mb not in FLEX_MEMORY_MB):
        raise ValueError('Unsupported Azure Flex function memory')
    frozen = reference(data_dir=data_dir)
    if control is None:
        from sebs.azure.control import AzureControl
        control = AzureControl
    # All commands in this context read metadata only; no registration or SQL.
    with control(subscription) as cli:
        providers = {p: cli.run(['provider','show','--namespace',p])['registrationState'] for p in PROVIDERS}
        skus = cli.run(['vm','list-skus','--location',region,'--resource-type','virtualMachines','--all'])
        usage = cli.run(['vm','list-usage','--location',region])
        uri = '/subscriptions/'+subscription+'/providers/Microsoft.Web/geoRegions?api-version=2024-04-01&sku=FlexConsumption'
        locations = cli.run(['rest','--method','get','--uri',uri])['value']
        flex = region.lower().replace(' ','') in {r['name'].lower().replace(' ','') for r in locations}
    result = {'checked_at': datetime.now(timezone.utc).isoformat(), 'subscription': subscription,
              'region': region, 'reference': frozen, 'providers': providers,
              'flex_consumption_region': flex, 'capacity': capacity(skus,usage,region),
              'allocation_decision': ('pending; no memory mismatch is silently accepted' if function_memory_mb is None else 'Explicit Azure allocation; historical AWS allocation retained, not resource-matched'),
              'selected_function_memory_mb': function_memory_mb,
              'selected_duckdb_threads': 2, 'selected_duckdb_memory_mb': 1536,
              'differences': [{'field':'function memory','aws':3008,'azure_selected':function_memory_mb,'azure_supported':list(FLEX_MEMORY_MB),'status':'cannot match saved AWS setting'},
                              {'field':'object storage','aws':'S3/httpfs','azure':'Blob/azure extension','status':'provider-specific adapter required'},
                              {'field':'function trigger','aws':'native LibraryTrigger/SDK','azure':'native HTTPTrigger','status':'record transport difference'},
                              {'field':'hardware, region and billing','status':'provider-specific; collect actual metadata and native meters'}],
              'ready_for_measurement': False,
              'blockers': ([] if function_memory_mb is not None else ['Resolve function-memory comparison']) +
                          ['Verify original SF10 file bytes',
                           'Implement/validate native Azure attachment, deployment, VM adapters and request/billing meters'],
              'resources_created': 0, 'benchmark_queries_submitted': 0}
    folder = Path(folder); folder.mkdir(parents=True,exist_ok=True)
    path = folder/('preflight-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')+'.json')
    temporary = path.with_suffix('.tmp');temporary.write_text(json.dumps(result,indent=2)+'\n');temporary.replace(path)
    print('Frozen AWS reference: 72 configurations, 216 observations; source hashes:',frozen['verified_source_hashes'])
    print('Core query/execution files exactly match the measured AWS ZIP.')
    print('Original SF10 input files present with matching size:',frozen['input']['size_matching_local_files'],'/ 46; byte identity not yet verified.')
    print('AWS function memory: 3008 MB; Azure selected:',function_memory_mb,'MB; Flex supported:',FLEX_MEMORY_MB)
    print('Providers:',providers);print('Flex Consumption region:',flex)
    for stage in result['capacity']['phases']:
        print(stage['phase'],'new vCPUs:',stage['new_vcpus_in_phase'],'quota headroom:',stage['quota_headroom'])
        for quota in stage['quotas']: print(' ',quota['name'],'used:',quota['used'],'limit:',quota['limit'],'needed:',quota['needed'])
    print('Saved:',path)
    print('Read-only preflight. No resources, provider registrations, uploads or SQL. No benchmark is ready to run yet.')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--subscription')
    parser.add_argument('--config',type=Path,default=ROOT/'configs/sql-postgresql-azure.json',help='Read only the existing subscription ID; no PostgreSQL resources used')
    parser.add_argument('--region',default='swedencentral')
    parser.add_argument('--state-dir',type=Path,default=ROOT/'results/sql-parallel-azure')
    parser.add_argument('--data-dir',type=Path)
    parser.add_argument('--function-memory-mb',type=int,choices=FLEX_MEMORY_MB,help='Explicit Azure allocation; records the difference from historical AWS 3008 MB')
    args = parser.parse_args()
    subscription = args.subscription or os.environ.get('AZURE_SUBSCRIPTION_ID')
    if not subscription:
        subscription = read(args.config)['deployment']['azure']['credentials']['subscription_id']
    if not re.fullmatch(r'[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}',subscription):
        parser.error('Provide the Azure subscription UUID with --subscription or AZURE_SUBSCRIPTION_ID')
    collect(subscription,args.region,args.state_dir,args.data_dir,function_memory_mb=args.function_memory_mb)


if __name__ == '__main__': main()

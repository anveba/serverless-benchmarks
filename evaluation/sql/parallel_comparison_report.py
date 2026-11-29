"""Offline EC2/Lambda latency and explicitly scoped allocation-cost comparison."""
import argparse
import json
from pathlib import Path
from statistics import mean

from evaluation.sql.parallel_cost_report import digest, positive, read, report as lambda_report
from evaluation.sql.postgres_cost_report import MONTH_SECONDS, rate, volume_monthly


def object_identity(items):
    keys = [item['key'] for item in items]
    if len(set(keys)) != len(keys):
        raise ValueError('Duplicate input object key')
    return sorted((item['key'], item['bytes'], item['etag'], item.get('version_id')) for item in items)


def allocation_rates(snapshot, inventory):
    rates = {}
    specs = {'gp3_gb_month': ('gp3-storage', 'EBS:VolumeUsage.gp3', 'GB-Mo'),
             'gp3_gibps_month': ('gp3-throughput', 'EBS:VolumeP-Throughput.gp3', 'GiBps-mo'),
             'gp3_iops_month': ('gp3-iops', 'EBS:VolumeP-IOPS.gp3', 'IOPS-Mo'),
             'ipv4_hour': ('vpc', 'USE1-PublicIPv4:InUseAddress', 'Hrs')}
    for resource in inventory['resources'].values():
        kind = resource['instance']['InstanceType']
        specs['compute_' + kind] = ('compute-' + kind, 'BoxUsage:' + kind, 'Hrs')
    for key, (name, usage, unit) in specs.items():
        catalog = read(snapshot / 'pricing' / (name + '.json'))
        if not any(f['Field'] == 'regionCode' and f['Value'] == 'us-east-1'
                   for f in catalog['request']['Filters']):
            raise ValueError('Price catalog is not scoped to us-east-1')
        rates[key] = rate(catalog, usage, unit)
    hourly = {}
    for role, resource in inventory['resources'].items():
        instance = resource['instance']
        if (instance.get('InstanceLifecycle') or instance['PlatformDetails'] != 'Linux/UNIX'
                or instance['Placement']['Tenancy'] != 'default'):
            raise ValueError('Expected on-demand shared Linux EC2')
        compute = rates['compute_' + instance['InstanceType']]['usd_per_unit']
        disk = sum(volume_monthly(v, rates) for v in resource['volumes']) * 3600 / MONTH_SECONDS
        ipv4 = rates['ipv4_hour']['usd_per_unit'] if instance.get('PublicIpAddress') else 0
        hourly[role] = {'compute': compute, 'disk': disk, 'public_ipv4': ipv4,
                        'subtotal': compute + disk + ipv4}
    return rates, hourly


def periodic_cost(hourly, interval_s, service_s):
    if not all(positive(x) for x in [hourly, interval_s, service_s]):
        raise ValueError('Expected finite positive rates/times')
    if interval_s < service_s:
        return None  # No unsupported serial steady-state throughput claim.
    return hourly * interval_s / 3600


def generate(state_dir, run_id, baseline_id, prices):
    state_dir, prices = Path(state_dir), Path(prices)
    plan = read(state_dir / 'preflight.json')
    inventory_path = prices / 'inventory.json'
    inventory = read(inventory_path)
    if inventory['region'] != 'us-east-1' or inventory['account'] != plan['account']:
        raise ValueError('Inventory differs from recorded account/region')
    for role, key in [('server', 'Server'), ('driver', 'Driver')]:
        if inventory['resources'][role]['instance']['InstanceId'] != plan['resources'][key]:
            raise ValueError('Inventory resource differs from frozen experiment')
    rates, hourly = allocation_rates(prices, inventory)
    native_dir = state_dir / 'native-sebs/runs' / run_id / 'collected/sql-parallel'
    trace = read(native_dir / 'trace.json')
    if not trace.get('coordinator_timing', '').startswith('v2:'):
        raise ValueError('Use the incremental coordinator campaign')
    if any(trace['input'][key] != plan['input'][key]
           for key in ['bucket', 'tables', 'scale_factor', 'access_mode']):
        raise ValueError('EC2/Lambda input differs')
    for key in ['memory', 'threads', 'duckdb-memory-mb', 'profile']:
        if trace['settings'][key] != plan['settings'][key]:
            raise ValueError('Execution settings differ')
    attachment = read(native_dir.parents[1] / 'attachment.json')
    if (attachment['code_sha256'] != plan['lambda_code_sha256']
            or attachment['input_objects'] != plan['input_objects']):
        raise ValueError('Native Lambda package differs')
    baseline = state_dir / 'runs' / baseline_id / 'collected'
    state, records = read(baseline / 'status.json'), read(baseline / 'records.json')
    if (state['state'] != 'complete' or state['valid'] != state['total']
            or state['total'] != len(records) or any(r.get('valid') is not True or
            r.get('failure') is not False or not positive(r.get('client_s')) for r in records)):
        raise ValueError('Baseline is incomplete/invalid')
    environment = read(baseline / 'environment.json')
    for moment in ['before', 'after']:
        server = environment['server_' + moment]
        if (server['package_sha256'] != plan['package_sha256'] or not server['package_members_match']
                or server['threads'] != plan['settings']['threads']
                or server['duckdb_memory_mb'] != plan['settings']['duckdb-memory-mb']
                or object_identity(environment['input_' + moment]) != object_identity(plan['input_objects'])):
            raise ValueError('Baseline package/input/settings differ')
    lambdas = lambda_report(prices, [native_dir])
    rows, intervals = [], []
    server_hour = hourly['server']['subtotal']
    for query in trace['settings']['queries']:
        ec2 = [r for r in records if r['query'] == query and r['backend'] == 'ec2'
               and r.get('first_request') is False]
        if not ec2:
            raise ValueError('Missing steady EC2 observations for ' + query)
        ec2_s = mean(r['client_s'] for r in ec2)
        for row in lambdas['rows']:
            if row['query'] != query or row['temperature'] != 'warm':
                continue
            cost = row['lambda_usd_per_query']
            rows.append({'query': query, 'mode': row['mode'], 'workers': row['workers'],
                         'ec2_n': len(ec2), 'lambda_n': row['observations'],
                         'ec2_mean_s': ec2_s, 'lambda_mean_s': row['mean_s'],
                         'speedup_vs_ec2': ec2_s / row['mean_s'],
                         'ec2_active_window_allocation_usd': server_hour * ec2_s / 3600,
                         'lambda_subtotal_usd': cost,
                         'backend_subtotal_equal_cost_interval_s': cost / server_hour * 3600})
            if row['mode'] == 'parallel' and row['workers'] == 8:
                for interval in [10, 60, 300]:
                    intervals.append({'query': query, 'arrival_interval_s': interval,
                        'ec2_server_allocation_usd_per_query': periodic_cost(server_hour, interval, ec2_s),
                        'lambda_subtotal_usd_per_query': cost,
                        'shared_driver_allocation_usd_per_query': hourly['driver']['subtotal'] * interval / 3600,
                        'lambda_latency_fits_interval': row['mean_s'] <= interval})
    files = [inventory_path, state_dir / 'preflight.json', baseline / 'records.json',
             baseline / 'environment.json', baseline / 'status.json', native_dir / 'trace.json',
             native_dir.parents[1] / 'attachment.json'] + sorted((prices / 'pricing').glob('*.json'))
    return {'scope': 'Preliminary cross-campaign latency and backend-subtotal allocation model; not total cost or invoice',
            'allocation_model_month_days': 30, 'allocation_hourly_usd': hourly, 'rates': rates,
            'rows': rows, 'periodic_model': intervals,
            'sources': [{'path': str(p), 'sha256': digest(p)} for p in files],
            'lambda_evidence': lambdas,
            'notes': [
                'EC2 excludes its first service request; Lambda includes only queries with every task known warm.',
                'Separate campaigns/harnesses and 2–3 samples: exploratory, not a paired performance test.',
                'Same recorded package/input/settings do not establish identical CPU capacity or data-cache state.',
                'EC2 active-window allocation prorates an already-running server; no per-query launch or billing-minimum model.',
                'Periodic costs assume an always-on serial EC2 server at stated intervals; this is a model, not new sparse measurements.',
                'Periodic Lambda costs reuse measured warm-query charges. Rare arrivals may cause cold starts; no arrival-dependent cold-start model is inferred.',
                'Lambda subtotal includes compute and invocations, excludes S3/storage/network/logging/coordination.',
                'EC2 subtotal includes compute, attached gp3 allocation and observed public IPv4, excludes S3/network/logging/authentication.',
                'Historical S3 GET/HEAD counts and complete campaign uptime are unknown; not zero.',
                'Driver is shared measurement infrastructure, shown separately. Keeping it running adds fixed cost to both alternatives.',
                'Equal-subtotal interval excludes the shared driver and missing costs; it is not a total-cost break-even.',
                'No free tier, credits, discounts or taxes; rates are saved list-price evidence.',
            ]}


def markdown(data):
    lines = ['# Parallel SQL versus single EC2', '', data['scope'], '',
             '## Current allocation rates', '']
    for role, costs in data['allocation_hourly_usd'].items():
        lines.append(f"- {role}: ${costs['subtotal']:.6f}/hour "
                     f"(compute ${costs['compute']:.6f}, disk ${costs['disk']:.6f}, IPv4 ${costs['public_ipv4']:.6f}).")
    lines += ['', '## Steady EC2 versus warm Lambda', '',
              '| Query | Lambda mode | Workers | EC2 n | Lambda n | EC2 s | Lambda s | Speedup vs EC2 | EC2 active-window USD | Lambda subtotal USD |',
              '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for r in data['rows']:
        lines.append(f"| {r['query']} | {r['mode']} | {r['workers']} | {r['ec2_n']} | {r['lambda_n']} | "
                     f"{r['ec2_mean_s']:.3f} | {r['lambda_mean_s']:.3f} | {r['speedup_vs_ec2']:.2f} | "
                     f"{r['ec2_active_window_allocation_usd']:.7f} | {r['lambda_subtotal_usd']:.7f} |")
    lines += ['', '## Modeled periodic arrivals, warm eight-worker Lambda', '',
              '| Query | Interval s | Always-on server USD/query | Warm Lambda subtotal USD/query | Shared driver USD/query (add to both) |',
              '|---|---:|---:|---:|---:|']
    for r in data['periodic_model']:
        value = r['ec2_server_allocation_usd_per_query']
        ec2 = 'unsupported serial rate' if value is None else f'{value:.7f}'
        lines.append(f"| {r['query']} | {r['arrival_interval_s']} | {ec2} | "
                     f"{r['lambda_subtotal_usd_per_query']:.7f} | {r['shared_driver_allocation_usd_per_query']:.7f} |")
    lines += ['', '## Equal backend-subtotal intervals (not total-cost break-even)', '']
    for r in data['rows']:
        if r['mode'] == 'parallel' and r['workers'] == 8:
            lines.append(f"- {r['query']}: {r['backend_subtotal_equal_cost_interval_s']:.2f} seconds/query.")
    lines += ['', '## Scope and limitations', ''] + ['- ' + note for note in data['notes']]
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--run-id', default='sf10-incremental-01')
    parser.add_argument('--baseline-run-id', default='single-baseline-01')
    parser.add_argument('--prices', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    data = generate(args.state_dir, args.run_id, args.baseline_run_id, args.prices)
    text = markdown(data)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, body in [('comparison-report.json', json.dumps(data, indent=2) + '\n'),
                       ('comparison-report.md', text)]:
        path = args.output_dir / name
        temporary = path.with_suffix(path.suffix + '.tmp')
        temporary.write_text(body)
        temporary.replace(path)
    print(text)
    print('Saved:', args.output_dir / 'comparison-report.json', args.output_dir / 'comparison-report.md')


if __name__ == '__main__':
    main()

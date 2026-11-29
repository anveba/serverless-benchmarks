"""Offline Lambda list-price accounting for native sql-parallel experiments.

S3, coordinator, data transfer and logging charges are explicitly excluded.
No AWS clients, deployments or query invocations are made by this module.
"""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
from statistics import mean

from evaluation.sql.postgres_cost_report import rate


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def native_ledger(directory):
    path = directory / 'invocations-processed.json'
    if not path.exists():
        path = directory / 'invocations.json'
    native = read(path)
    if native['config']['experiments']['architecture'] != 'x64':
        raise ValueError('This rate selector supports x64 Lambda only')
    deployment = native['config']['deployment']
    if deployment['name'] != 'aws' or deployment['region'] != 'us-east-1':
        raise ValueError('Expected an AWS us-east-1 experiment')
    ledger = {}
    for invocations in native['_invocations'].values():
        for request_id, execution in invocations.items():
            if request_id in ledger:
                raise ValueError('Duplicate native invocation ID')
            billing = execution['billing']
            if not positive(billing.get('_memory')) or not positive(billing.get('_billed_time')):
                raise ValueError('Missing native billed duration/memory for ' + request_id)
            usage = billing['_memory'] / 1024 * billing['_billed_time'] / 1000
            if billing.get('_gb_seconds') is not None and not math.isclose(
                    usage, billing['_gb_seconds'], rel_tol=1e-6, abs_tol=1e-6):
                raise ValueError('Inconsistent native GB-seconds for ' + request_id)
            ledger[request_id] = {'gb_seconds': usage,
                                 'cold': execution.get('stats', {}).get('cold_start')}
    return ledger, path


def rows_from(directory, rates):
    directory = Path(directory)
    state = read(directory / 'status.json')
    runs = read(directory / 'runs.json')
    if (state['state'] != 'complete' or state['completed'] != state['total'] or
            len(runs) != state['completed'] or not runs or
            any(r.get('valid') is not True or not positive(r.get('client_s')) for r in runs)):
        raise ValueError('Only complete, validated runs can enter this comparison: ' + str(directory))
    tasks = read(directory / 'tasks.json')
    ledger, native_path = native_ledger(directory)
    run_ids = [r['run_id'] for r in runs]
    if len(set(run_ids)) != len(run_ids):
        raise ValueError('Duplicate run ID')
    seen = set()
    task_map = defaultdict(list)
    for task in tasks:
        request_id = task.get('request_id')
        if (task['run_id'] not in run_ids or task.get('failure') is not False or
                task.get('outcome') != 'response' or request_id not in ledger or request_id in seen):
            raise ValueError('Failed, unknown, duplicate or unbilled task; do not discard its cost')
        seen.add(request_id)
        task_map[task['run_id']].append(ledger[request_id])
    if seen != set(ledger):
        raise ValueError('Unattributed native invocations; do not discard their cost')
    groups = defaultdict(list)
    for run in runs:
        invocations = task_map[run['run_id']]
        if not invocations:
            raise ValueError('Query has no recorded invocations')
        flags = [i['cold'] for i in invocations]
        temperature = 'cold' if any(f is True for f in flags) else (
            'warm' if all(f is False for f in flags) else 'unknown')
        usage = sum(i['gb_seconds'] for i in invocations)
        sample = {'latency': run['client_s'], 'gb_seconds': usage, 'invocations': len(invocations),
                  'compute_usd': usage * rates['compute']['usd_per_unit'],
                  'requests_usd': len(invocations) * rates['request']['usd_per_unit']}
        groups[(run['query'], run['mode'], run['workers'], 'all')].append(sample)
        groups[(run['query'], run['mode'], run['workers'], temperature)].append(sample)
    rows = []
    for (query, mode, workers, temperature), samples in groups.items():
        compute = sum(s['compute_usd'] for s in samples)
        requests = sum(s['requests_usd'] for s in samples)
        rows.append({'study': str(directory), 'query': query, 'mode': mode, 'workers': workers,
                     'temperature': temperature, 'observations': len(samples),
                     'mean_s': mean(s['latency'] for s in samples),
                     'native_invocations': sum(s['invocations'] for s in samples),
                     'billed_GB_seconds': sum(s['gb_seconds'] for s in samples),
                     'compute_usd': compute, 'invocation_usd': requests,
                     'lambda_subtotal_usd': compute + requests,
                     'lambda_usd_per_query': (compute + requests) / len(samples)})
    for row in rows:
        baseline = next((r for r in rows if r['query'] == row['query'] and
                         r['temperature'] == row['temperature'] and r['mode'] == 'single'), None)
        row.update(speedup=None, relative_lambda_cost=None, lambda_cost_efficiency=None)
        if baseline is not None:
            speedup = baseline['mean_s'] / row['mean_s']
            relative_cost = row['lambda_usd_per_query'] / baseline['lambda_usd_per_query']
            row.update(speedup=speedup, relative_lambda_cost=relative_cost,
                       lambda_cost_efficiency=speedup / relative_cost)
    return rows, {'directory': str(directory), 'native_file': str(native_path),
                  'native_sha256': digest(native_path), 'runs_sha256': digest(directory / 'runs.json'),
                  'tasks_sha256': digest(directory / 'tasks.json')}


def report(price_directory, run_directories):
    price_directory = Path(price_directory)
    catalog_path = price_directory / 'pricing/lambda.json'
    catalog = read(catalog_path)
    filters = catalog['request']['Filters']
    if catalog['request']['ServiceCode'] != 'AWSLambda' or not any(
            f['Field'] == 'regionCode' and f['Value'] == 'us-east-1' for f in filters):
        raise ValueError('Expected saved AWSLambda us-east-1 pricing evidence')
    rates = {'compute': rate(catalog, 'Lambda-GB-Second', 'Lambda-GB-Second'),
             'request': rate(catalog, 'Request', 'Requests')}
    rows, sources, used = [], [], set()
    for directory in run_directories:
        directory = Path(directory)
        if directory.resolve() in used:
            raise ValueError('Duplicate input directory')
        used.add(directory.resolve())
        new_rows, source = rows_from(directory, rates)
        rows.extend(new_rows)
        sources.append(source)
    return {'generated_at': datetime.now(timezone.utc).isoformat(),
            'scope': 'Gross on-demand Lambda compute and invocation charges at saved first-tier USD list rates',
            'exclusions': ['S3 requests and storage', 'coordinator/EC2', 'network transfer',
                           'CloudWatch', 'free tier, credits, discounts and taxes'],
            'metric': 'Speedup / relative Lambda cost per query; baseline=1, higher is better. '
                      'A tradeoff score, not percentage dollar savings.',
            'rates': rates, 'price_file': str(catalog_path), 'price_sha256': digest(catalog_path),
            'sources': sources, 'rows': rows}


def markdown(data):
    def fmt(value):
        return 'n/a' if value is None else f'{value:.2f}'
    lines = ['# Parallel SQL Lambda cost report', '', data['scope'], '']
    for selection, title in [('all', 'All observations'), ('warm', 'Warm-only observations')]:
        lines += ['## ' + title, '',
                  '| Query | Mode | Workers | n | Mean s | Speedup | Lambda USD/query | Relative Lambda cost | Speedup per relative Lambda cost |',
                  '|---|---|---:|---:|---:|---:|---:|---:|---:|']
        query_order = {query: index for index, query in enumerate(
            dict.fromkeys(r['query'] for r in data['rows']))}
        ordered = sorted(data['rows'], key=lambda r: (query_order[r['query']],
                         r['mode'] != 'single', r['workers']))
        for row in ordered:
            if row['temperature'] != selection:
                continue
            lines.append(f"| {row['query']} | {row['mode']} | {row['workers']} | {row['observations']} | "
                         f"{row['mean_s']:.3f} | {fmt(row['speedup'])} | {row['lambda_usd_per_query']:.7f} | "
                         f"{fmt(row['relative_lambda_cost'])} | {fmt(row['lambda_cost_efficiency'])} |")
        lines.append('')
    lines += ['Compute USD = native billed GB-seconds × USD/GB-second. Invocation USD = '
              'recorded Lambda executions × USD/request. All partial, shuffle, join and merge invocations count.', '',
              data['metric'], '', 'Excluded: ' + '; '.join(data['exclusions']) + '.', '',
              'Warm means every task was known warm, not that input caches were identical. '
              'All/warm/cold subsets overlap; do not sum their charges together.', '', '## Rate evidence', '']
    for name, selected in data['rates'].items():
        lines.append(f"- {name}: {selected['usd_per_unit']} USD/{selected['unit']}; "
                     f"effective {selected['effective_date']}; SKU {selected['sku']}.")
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prices', type=Path, required=True)
    parser.add_argument('--runs', type=Path, action='append', required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    data = report(args.prices, args.runs)
    text = markdown(data)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, content in [('lambda-cost-report.json', json.dumps(data, indent=2) + '\n'),
                          ('lambda-cost-report.md', text)]:
        target = args.output_dir / name
        temporary = target.with_suffix(target.suffix + '.tmp')
        temporary.write_text(content)
        temporary.replace(target)
    print(text)
    print('Saved:', args.output_dir / 'lambda-cost-report.json', args.output_dir / 'lambda-cost-report.md')


if __name__ == '__main__':
    main()

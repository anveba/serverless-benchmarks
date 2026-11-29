"""Offline S3 diagnostic pricing and a separate cross-campaign subtotal model."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

from evaluation.sql.parallel_cost_report import read, digest, report as lambda_report
from evaluation.sql.postgres_cost_report import rate


def count(value):
    if type(value) is not int or value < 0:
        raise ValueError('Expected a nonnegative integer request count')
    return value


def request_counts(measurement, include_completed=False):
    evidence = measurement['s3_requests']
    totals = {'get': 0, 'head': 0, 'put': 0}
    for row in evidence['duckdb_http']:
        if row['method'] not in ('GET', 'HEAD') or str(row['status']) not in ('200', '206'):
            raise ValueError('Unsupported method or HTTP error; inspect request evidence before pricing')
        totals[row['method'].lower()] += count(row['count'])
    for method in ['get', 'head']:
        if measurement[method + '_requests'] != totals[method]:
            raise ValueError('DuckDB request counters disagree')
    completed = 0
    multipart = {}
    for operation, row in evidence['sdk'].items():
        # 'put' is retained as the legacy Tier1 write-request field. Multipart
        # initiation/completion POSTs and each part PUT are separately billed.
        key = {'PutObject': 'put', 'CreateMultipartUpload': 'put',
               'UploadPart': 'put', 'CompleteMultipartUpload': 'put',
               'GetObject': 'get', 'HeadObject': 'head'}.get(operation)
        if key is None:
            raise ValueError('Unmapped SDK operation; inspect before pricing: ' + operation)
        attempts = count(row['http_attempts'])
        if (count(row['api_calls']) != attempts
                or sum(count(v) for v in row['http_statuses'].values()) != attempts
                or any(str(status) not in ('200', '206') for status in row['http_statuses'])):
            raise ValueError('SDK retry/error/coverage mismatch; inspect before pricing')
        totals[key] += attempts
        if operation in ('PutObject', 'CompleteMultipartUpload'):
            completed += attempts
        if operation in ('CreateMultipartUpload', 'UploadPart', 'CompleteMultipartUpload'):
            multipart[operation] = attempts
    initiated = multipart.get('CreateMultipartUpload', 0)
    if (initiated != multipart.get('CompleteMultipartUpload', 0)
            or multipart.get('UploadPart', 0) < initiated
            or (multipart.get('UploadPart', 0) and not initiated)):
        raise ValueError('Incomplete multipart upload accounting; inspect before pricing')
    if include_completed:
        totals['completed_uploads'] = completed
    return totals


def generate(diagnostic, performance, prices):
    diagnostic, performance, prices = map(Path, [diagnostic, performance, prices])
    dtrace, ptrace = read(diagnostic / 'trace.json'), read(performance / 'trace.json')
    if not dtrace['settings'].get('s3-accounting') or not dtrace['settings']['profile']:
        raise ValueError('Expected the instrumented S3 diagnostic')
    if ptrace['settings']['profile'] or ptrace['settings'].get('s3-accounting', False):
        raise ValueError('Use a separate profile-off performance campaign')
    for key in ['bucket', 'tables', 'scale_factor', 'access_mode']:
        if dtrace['input'][key] != ptrace['input'][key]:
            raise ValueError('Diagnostic/performance input differs')
    for key in ['memory', 'threads', 'duckdb-memory-mb', 'access-mode']:
        if dtrace['settings'][key] != ptrace['settings'][key]:
            raise ValueError('Diagnostic/performance allocation differs')
    diagnostic_lambda = lambda_report(prices, [diagnostic])
    performance_lambda = lambda_report(prices, [performance])
    catalog_path = prices / 'pricing/s3.json'
    catalog = read(catalog_path)
    if catalog['request']['ServiceCode'] != 'AmazonS3' or not any(
            f['Field'] == 'regionCode' and f['Value'] == 'us-east-1' for f in catalog['request']['Filters']):
        raise ValueError('Expected S3 us-east-1 price evidence')
    rates = {'read': rate(catalog, 'Requests-Tier2', 'Requests'),
             'write': rate(catalog, 'Requests-Tier1', 'Requests')}
    tasks = read(diagnostic / 'tasks.json')
    runs = read(diagnostic / 'runs.json')
    groups = defaultdict(list)
    for run in runs:
        totals = {'get': 0, 'head': 0, 'put': 0, 'objects': 0, 'output_bytes': 0, 'completed_uploads': 0}
        selected = [task for task in tasks if task['run_id'] == run['run_id']]
        for task in selected:
            response = task['response']
            measurement = response['measurement']
            if run['mode'] == 'single':
                measurement = measurement['queries'][run['query']]
            observed = request_counts(measurement, include_completed=True)
            for name, value in observed.items(): totals[name] += value
            result = response['result']
            totals['objects'] += int('key' in result) + sum(len(v) for v in result.get('partitions', {}).values())
            totals['output_bytes'] += result.get('bytes_written', 0)
        if totals['completed_uploads'] != totals['objects']:
            raise ValueError('Completed uploads do not reconcile with recorded intermediate objects')
        totals['s3_requests_usd'] = ((totals['get'] + totals['head']) * rates['read']['usd_per_unit']
                                      + totals['put'] * rates['write']['usd_per_unit'])
        groups[(run['query'], run['mode'], run['workers'])].append(totals)
    rows, modeled = [], []
    for key, samples in groups.items():
        averaged = {name: sum(s[name] for s in samples) / len(samples) for name in samples[0]}
        row = {'query': key[0], 'mode': key[1], 'workers': key[2], 'diagnostic_n': len(samples), **averaged}
        actual = next(r for r in diagnostic_lambda['rows'] if
                      (r['query'], r['mode'], r['workers'], r['temperature']) == (*key, 'all'))
        row['diagnostic_lambda_usd'] = actual['lambda_usd_per_query']
        row['diagnostic_lambda_plus_s3_requests_usd'] = row['diagnostic_lambda_usd'] + row['s3_requests_usd']
        rows.append(row)
        for source in performance_lambda['rows']:
            if (source['query'], source['mode'], source['workers']) != key or source['temperature'] != 'warm':
                continue
            modeled.append({'query': key[0], 'mode': key[1], 'workers': key[2],
                            'warm_performance_n': source['observations'], 'diagnostic_n': len(samples),
                            'mean_s': source['mean_s'], 'speedup_vs_single_lambda': source['speedup'],
                            'performance_lambda_usd': source['lambda_usd_per_query'],
                            'diagnostic_s3_usd': row['s3_requests_usd'],
                            'modeled_subtotal_usd': source['lambda_usd_per_query'] + row['s3_requests_usd']})
    for row in modeled:
        baseline = next(r for r in modeled if r['query'] == row['query'] and r['mode'] == 'single')
        row['relative_modeled_subtotal'] = row['modeled_subtotal_usd'] / baseline['modeled_subtotal_usd']
    sources = [diagnostic / 'trace.json', diagnostic / 'tasks.json', diagnostic / 'runs.json',
               performance / 'trace.json', catalog_path]
    return {'scope': 'Measured S3 diagnostic requests and separately modeled Lambda + S3 request subtotals',
            'rates': rates, 'write_request_definition': 'Legacy put field counts Tier1 API requests: PutObject, CreateMultipartUpload, UploadPart, CompleteMultipartUpload',
            'multipart_pricing_reference': 'https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html',
            'diagnostic_rows': rows, 'modeled_warm_rows': modeled,
            'diagnostic_lambda_evidence': diagnostic_lambda, 'performance_lambda_evidence': performance_lambda,
            'sources': [{'path': str(p), 'sha256': digest(p)} for p in sources],
            'notes': [
                'S3 measurements belong to a new profiled diagnostic, not historical performance-campaign request meters.',
                'The warm model adds diagnostic mean S3 charges to profile-off Lambda charges; it is not one measured total.',
                'A single S3 observation per configuration does not establish cache/retry/arrival-independent request counts.',
                'Diagnostic billed compute differs due to profiling and cold starts; it is recorded separately.',
                'Unknown SDK operations, retries, HTTP errors and counter mismatches are rejected rather than silently priced.',
                'Write API requests include each multipart initiation, part and completion; completed objects are reconciled separately.',
                'Only query-task S3 requests are included. Setup/preflight/control/report-upload requests are separate.',
                'S3 input/intermediate retention, network, CloudWatch, coordinator, authentication and complete campaign uptime remain excluded.',
                'EC2-side S3 request counts have not been measured in this diagnostic. Do not infer them from Lambda counts.',
                'No free tier, credits, discounts or taxes applied. This is not total cost or an invoice.',
            ]}


def markdown(data):
    lines = ['# S3 request accounting', '', data['scope'], '',
             '| Query | Mode | Workers | Diagnostic n | GET | HEAD | Write API requests | S3 request USD/query |',
             '|---|---|---:|---:|---:|---:|---:|---:|']
    for r in data['diagnostic_rows']:
        lines.append(f"| {r['query']} | {r['mode']} | {r['workers']} | {r['diagnostic_n']} | "
                     f"{r['get']:.0f} | {r['head']:.0f} | {r['put']:.0f} | {r['s3_requests_usd']:.7f} |")
    lines += ['', '## Cross-campaign warm subtotal model (not a measured total)', '',
              '| Query | Mode | Workers | Warm n | Profile-off Lambda USD | Diagnostic S3 USD | Modeled subtotal USD | Relative modeled subtotal |',
              '|---|---|---:|---:|---:|---:|---:|---:|']
    for r in data['modeled_warm_rows']:
        lines.append(f"| {r['query']} | {r['mode']} | {r['workers']} | {r['warm_performance_n']} | "
                     f"{r['performance_lambda_usd']:.7f} | {r['diagnostic_s3_usd']:.7f} | "
                     f"{r['modeled_subtotal_usd']:.7f} | {r['relative_modeled_subtotal']:.2f} |")
    lines += ['', '## Scope', ''] + ['- ' + note for note in data['notes']]
    lines += ['', '## Saved rate evidence', '']
    for name, selected in data['rates'].items():
        lines.append(f"- {name}: {selected['usd_per_unit']} USD/{selected['unit']}; "
                     f"effective {selected['effective_date']}; SKU {selected['sku']}.")
    return '\n'.join(lines) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--diagnostic', type=Path, required=True)
    parser.add_argument('--performance', type=Path, required=True)
    parser.add_argument('--prices', type=Path, required=True)
    parser.add_argument('--output-dir', type=Path, required=True)
    args = parser.parse_args()
    data = generate(args.diagnostic, args.performance, args.prices)
    text = markdown(data)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, body in [('s3-cost-report.json', json.dumps(data, indent=2) + '\n'), ('s3-cost-report.md', text)]:
        path = args.output_dir / name
        tmp = path.with_suffix(path.suffix + '.tmp')
        tmp.write_text(body); tmp.replace(path)
    print(text)
    print('Saved:', args.output_dir / 's3-cost-report.json', args.output_dir / 's3-cost-report.md')


if __name__ == '__main__': main()

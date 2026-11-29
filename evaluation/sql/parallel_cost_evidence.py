"""Read-only allocation and list-price evidence for the owned parallel SQL study.

No SQL, Lambda invocation, SSM command, deployment or configuration update.
Current allocations and public prices do not establish historical uptime or an invoice.
"""
import argparse
from datetime import datetime, timezone
from pathlib import Path

from evaluation.sql.parallel_ec2 import live_context
from evaluation.sql.postgres_costs import (
    collect_prices, instance_inventory, price_queries, save, stack_inventory,
)


def collect(state_dir, output_dir, session=None):
    _, plan, client = live_context(state_dir, session)
    if plan['region'] != 'us-east-1':
        raise ValueError('Price selectors currently support us-east-1 only')
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    folder = Path(output_dir) / stamp
    if folder.exists():
        raise ValueError('Snapshot already exists; preserve prior evidence')
    owned = stack_inventory(client('cloudformation'), plan['stack_id'])
    report = {
        'captured_at': datetime.now(timezone.utc).isoformat(),
        'region': plan['region'], 'account': plan['account'],
        'scope': 'Read-only owned EC2 allocations and current public list prices; no queries or cloud mutations',
        'resources': {}, 'stack': owned,
        'notes': [
            'LaunchTime is not cumulative billable uptime; reconcile stops/restarts and cleanup separately.',
            'Server EC2 is the provisioned query backend. Driver EC2 is the shared benchmark coordinator.',
            'Do not charge the comparison server to the Lambda-only alternative.',
            'Current public rates are not a historical invoice; no free tier, credits or discounts applied.',
            'Profile-off runs lack exact historical S3 GET/HEAD counts; their cost is unknown, not zero.',
            'Recorded intermediate objects/bytes do not establish GET counts or storage retention duration.',
            'No per-query total-cost advantage is established by this snapshot alone.',
        ],
    }
    types = set()
    ec2 = client('ec2')
    for role, key in [('server', 'Server'), ('driver', 'Driver')]:
        item = instance_inventory(ec2, plan['resources'][key], owned)
        report['resources'][role] = item
        types.add(item['instance']['InstanceType'])
        save(folder / 'inventory.json', report)
        print(role + ':', item['instance']['InstanceType'], item['instance']['State']['Name'],
              'disk GiB=' + str(sum(v['Size'] for v in item['volumes'])), flush=True)
    queries = price_queries(plan['region'], types)
    queries['s3'] = ('AmazonS3', {'regionCode': plan['region']})
    status = collect_prices(client('pricing'), queries, folder / 'pricing')
    save(folder / 'pricing-status.json', status)
    save(Path(output_dir) / 'latest.json', {'directory': str(folder.resolve()),
                                          'pricing_complete': status['complete']})
    for name, count in status['product_counts'].items():
        print('Price products', name + ':', count)
    for name, error in status['errors'].items():
        print('Unresolved pricing', name + ':', error)
    print('Saved:', folder)
    print('No SQL, Lambda invocations or cloud changes. Allocation/pricing evidence only; historical S3 reads remain unknown.')
    return report, status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--output-dir', type=Path, default=Path('results/sql-parallel-aws-costs/infrastructure'))
    args = parser.parse_args()
    collect(args.state_dir, args.output_dir)


if __name__ == '__main__':
    main()

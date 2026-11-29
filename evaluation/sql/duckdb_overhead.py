"""Preflight a fresh AWS DuckDB overhead study; no resource creation or SQL."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess


def digest(path):
    result = hashlib.sha256()
    with path.open('rb') as stream:
        while block := stream.read(4 * 1024 * 1024): result.update(block)
    return result.hexdigest()


def check_data(folder):
    data = json.loads((folder / 'local-data.json').read_text())
    if data['duckdb'] != '2.0.0' or data['scale_factor'] != 1:
        raise ValueError('Requires generated DuckDB 2.0.0 SF1 inputs')
    identities = set()
    for item in data['files']:
        path = Path(item['path'])
        if path.stat().st_size != item['bytes'] or digest(path) != item['sha256']:
            raise ValueError('Local input changed: ' + str(path))
        identity = (item['table'], item['name'])
        if identity in identities: raise ValueError('Duplicate input file')
        identities.add(identity)
    if {t for t, n in identities} != {'customer', 'orders', 'lineitem', 'supplier', 'nation'}:
        raise ValueError('Missing TPC-H tables')
    return data


def preflight(folder, region):
    import boto3
    from botocore.exceptions import ClientError
    data = check_data(folder)
    from . import duckdb_overhead_runner as runner
    source = Path(runner.__file__)
    query_source = Path(runner.queries().__file__)
    docker = subprocess.run(['docker', 'info', '--format', '{{.ServerVersion}} {{.OSType}}/{{.Architecture}}'],
                            check=True, capture_output=True, text=True, timeout=30).stdout.strip()
    ec2 = boto3.client('ec2', region_name=region)
    account = boto3.client('sts', region_name=region).get_caller_identity()['Account']
    vpcs = ec2.describe_vpcs(Filters=[{'Name': 'is-default', 'Values': ['true']}])['Vpcs']
    if len(vpcs) != 1: raise ValueError('Expected one default VPC; explicit networking required otherwise')
    vpc = vpcs[0]['VpcId']
    subnets = ec2.describe_subnets(Filters=[{'Name': 'vpc-id', 'Values': [vpc]}])['Subnets']
    routes = ec2.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vpc]}])['RouteTables']
    main = next((r for r in routes if any(a.get('Main') for a in r['Associations'])), None)
    offers = ec2.describe_instance_type_offerings(LocationType='availability-zone',
        Filters=[{'Name': 'instance-type', 'Values': ['m7i-flex.large']}])['InstanceTypeOfferings']
    zones = {o['Location'] for o in offers}
    candidates = []
    for subnet in subnets:
        table = next((r for r in routes if any(a.get('SubnetId') == subnet['SubnetId'] for a in r['Associations'])), main)
        public = table and any(r.get('DestinationCidrBlock') == '0.0.0.0/0'
            and r.get('GatewayId', '').startswith('igw-') and r.get('State') == 'active' for r in table['Routes'])
        if public and subnet['AvailabilityZone'] in zones and subnet.get('AvailableIpAddressCount', 0) >= 2:
            candidates.append(subnet)
    if not candidates: raise ValueError('No default-VPC subnet with Internet Gateway route and eligible VM offering')
    selected = sorted(candidates, key=lambda r: (r['AvailabilityZone'], r['SubnetId']))[0]
    images = ec2.describe_images(Owners=['099720109477'], Filters=[
        {'Name': 'name', 'Values': ['ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*']},
        {'Name': 'state', 'Values': ['available']}, {'Name': 'architecture', 'Values': ['x86_64']},
        {'Name': 'virtualization-type', 'Values': ['hvm']}])['Images']
    if not images: raise ValueError('No suitable Ubuntu 24.04 image')
    image = max(images, key=lambda r: r['CreationDate'])
    instance_type = ec2.describe_instance_types(InstanceTypes=['m7i-flex.large'])['InstanceTypes'][0]
    quota = None; quota_error = None
    try:
        quota = boto3.client('service-quotas', region_name=region).get_service_quota(
            ServiceCode='ec2', QuotaCode='L-1216C47A')['Quota']['Value']
    except ClientError as error:
        quota_error = error.response['Error']['Code']
    running = []
    for page in ec2.get_paginator('describe_instances').paginate(Filters=[
            {'Name': 'instance-state-name', 'Values': ['pending', 'running']} ]):
        running += [i for r in page['Reservations'] for i in r['Instances']]
    used = 0
    types = sorted({i['InstanceType'] for i in running})
    cpus = {}
    for offset in range(0, len(types), 100):
        for item in ec2.describe_instance_types(InstanceTypes=types[offset:offset+100])['InstanceTypes']:
            cpus[item['InstanceType']] = item['VCpuInfo']['DefaultVCpus']
    used = sum(cpus[i['InstanceType']] for i in running)
    needed = 2 * instance_type['VCpuInfo']['DefaultVCpus']
    result = {'checked_at': datetime.now(timezone.utc).isoformat(), 'region': region, 'account': account,
        'vpc_id': vpc, 'subnet_id': selected['SubnetId'], 'zone': selected['AvailabilityZone'],
        'ami': image['ImageId'], 'image_name': image['Name'], 'instance_type': 'm7i-flex.large',
        'instance_vcpus': instance_type['VCpuInfo']['DefaultVCpus'], 'instance_memory_mib': instance_type['MemoryInfo']['SizeInMiB'],
        'free_tier_eligible': instance_type.get('FreeTierEligible'),
        'standard_vcpu_quota': quota, 'quota_error': quota_error,
        'conservative_regional_active_vcpus': used, 'planned_vcpus': needed,
        'quota_headroom': None if quota is None else used + needed <= quota,
        'note': 'Active vCPU estimate includes every instance family, so can overestimate Standard-quota usage; capacity is not reserved.',
        'docker': docker, 'input_files': len(data['files']), 'input_bytes': data['total_bytes'],
        'source_sha256': {'runner': digest(source), 'queries': digest(query_source)},
        'diagnostic': {'duckdb': '2.0.0', 'threads': 2, 'memory_limit': '1536MB',
            'function_memory_mib': 2048, 'fresh_connection': True, 'external_file_cache': False,
            'variants': ['noop', 's3/profile-off', 's3/profile-on', 'local/profile-off'],
            'driver_max_in_flight': 1}, 'resources_created': 0, 'benchmark_queries': 0}
    destination = folder / 'preflights' / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ') + '.json')
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(result, indent=2) + '\n')
    print('Input hashes verified:', len(data['files']), 'files')
    print('Docker:', docker)
    print('VM candidate:', result['instance_type'], result['zone'], result['ami'])
    print('Each VM:', result['instance_vcpus'], 'vCPUs;', result['instance_memory_mib'], 'MiB')
    print('Two-VM quota headroom:', result['quota_headroom'], 'quota:', quota, 'active estimate:', used)
    print('Free-tier eligible:', result['free_tier_eligible'])
    print('Saved:', destination)
    print('Read-only AWS preflight; no resources created and no benchmark queries executed.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['preflight'])
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-aws-overhead'))
    parser.add_argument('--region', default='us-east-1')
    args = parser.parse_args()
    preflight(args.state_dir, args.region)


if __name__ == '__main__': main()

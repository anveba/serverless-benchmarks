"""Guarded provisioning of a bounded native SQL EC2 cluster; queries are separate."""
import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shlex
import shutil
import uuid
from zipfile import ZipFile

from evaluation.sql.parallel_ec2 import live_context, read, save
from evaluation.sql.parallel_ec2_replay import expected_answers
from evaluation.sql.parallel_ec2_s3 import require_idle


def worker_counts(workers):
    if type(workers) is not int or workers not in (4, 8):
        raise ValueError('This study supports a maximum of 4 or 8 query workers')
    return [n for n in [1, 2, 4, 8] if n <= workers]


def bootstrap(image):
    script = '''#!/bin/bash
set -euo pipefail
exec > /var/log/sebs-sql-cluster-bootstrap.log 2>&1
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io python3-venv
systemctl enable --now docker
mkdir -p /opt/sebs-overhead
python3 -m venv /opt/sebs-overhead/control
/opt/sebs-overhead/control/bin/pip install boto3==1.43.123
docker pull --platform linux/amd64 __IMAGE__
touch /opt/sebs-overhead/cluster-bootstrap.complete
echo CLUSTER_BOOTSTRAP_READY
'''.replace('__IMAGE__', shlex.quote(image))
    return base64.b64encode(script.encode()).decode()


def template(plan):
    worker_counts(plan['max_workers'])
    resources = {
        'StageAccess': {'Type': 'AWS::IAM::Policy', 'Properties': {
            'PolicyName': 'SeBSSqlStages-' + plan['owner'][:16], 'Roles': [plan['role_name']],
            'PolicyDocument': {'Version': '2012-10-17', 'Statement': [
                {'Effect': 'Allow', 'Action': ['s3:GetObject', 's3:PutObject'],
                 'Resource': 'arn:aws:s3:::' + plan['input']['bucket']['bucket'] + '/' +
                             plan['input']['bucket']['output'] + '/' + plan['stage_prefix'] + '/*'}]}}},
        'StageIngress': {'Type': 'AWS::EC2::SecurityGroupIngress', 'Properties': {
            'GroupId': plan['server_group'], 'SourceSecurityGroupId': plan['driver_group'],
            'IpProtocol': 'tcp', 'FromPort': 8081, 'ToPort': 8081}},
    }
    outputs = {'Worker1Id': {'Value': plan['server_id']}, 'Worker1Ip': {'Value': plan['server_ip']}}
    for index in range(2, plan['max_workers'] + 1):
        name = 'Worker' + str(index)
        resources[name] = {'Type': 'AWS::EC2::Instance', 'DependsOn': ['StageAccess', 'StageIngress'],
            'Properties': {'ImageId': plan['ami'], 'InstanceType': plan['instance_type'],
                'IamInstanceProfile': plan['instance_profile'],
                'MetadataOptions': {'HttpTokens': 'required', 'HttpEndpoint': 'enabled', 'HttpPutResponseHopLimit': 2},
                'NetworkInterfaces': [{'DeviceIndex': '0', 'SubnetId': plan['subnet_id'],
                                      'GroupSet': [plan['server_group']], 'AssociatePublicIpAddress': True}],
                'BlockDeviceMappings': [{'DeviceName': plan['root_device'], 'Ebs': {
                    'VolumeSize': 30, 'VolumeType': 'gp3', 'DeleteOnTermination': True}}],
                'UserData': bootstrap(plan['container_image']),
                'Tags': [{'Key': 'Name', 'Value': plan['stack_name'] + '-w' + str(index)},
                         {'Key': 'sebs.sql.cluster.owner', 'Value': plan['owner']}]}}
        outputs[name + 'Id'] = {'Value': {'Ref': name}}
        outputs[name + 'Ip'] = {'Value': {'Fn::GetAtt': [name, 'PrivateIp']}}
    return {'AWSTemplateFormatVersion': '2010-09-09',
            'Description': 'Bounded SQL stage workers reusing the owned SeBS network, role and first server',
            'Resources': resources, 'Outputs': outputs}


def public_route(ec2, subnet_id, vpc_id):
    tables = ec2.describe_route_tables(Filters=[{'Name': 'association.subnet-id', 'Values': [subnet_id]}])['RouteTables']
    if not tables:
        tables = ec2.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vpc_id]},
                                                   {'Name': 'association.main', 'Values': ['true']}])['RouteTables']
    return any(route.get('DestinationCidrBlock') == '0.0.0.0/0'
               and route.get('GatewayId', '').startswith('igw-') and route.get('State') == 'active'
               for table in tables for route in table['Routes'])


def preflight(foundation, directory, cache, workers=8, session=None):
    counts = worker_counts(workers)
    _, original, client = live_context(foundation, session)
    directory = Path(directory)
    require_idle(Path(foundation), client)
    # Preserve the completed EC2 request diagnostic as a reference, not a timing baseline.
    diag = Path(foundation) / 'ec2-s3/ec2-s3-01/collected'
    state = read(diag / 'status.json')
    if state['state'] != 'complete' or state['valid'] != 3:
        raise ValueError('Collect the completed three-query EC2 S3 diagnostic first')
    existing = directory / 'plan.json'
    if existing.exists():
        plan = read(existing)
        if plan['max_workers'] != workers:
            raise ValueError('Existing cluster plan has a different capacity; do not replace it')
        if (directory / 'deployment.json').exists():
            raise ValueError('A deployment is already recorded; inspect it instead of replacing the plan')
        owner = plan['owner']
    else:
        owner = uuid.uuid4().hex
    ec2 = client('ec2')
    response = ec2.describe_instances(InstanceIds=[original['resources']['Server'], original['resources']['Driver']])
    instances = {i['InstanceId']: i for reservation in response['Reservations'] for i in reservation['Instances']}
    server, driver = [instances[original['resources'][name]] for name in ['Server', 'Driver']]
    for instance, group in [(server, original['resources']['ServerGroup']), (driver, original['resources']['DriverGroup'])]:
        if (instance['State']['Name'] != 'running' or instance['Architecture'] != 'x86_64'
                or group not in [g['GroupId'] for g in instance['SecurityGroups']]):
            raise ValueError('Owned server/driver allocation or security-group identity differs')
    if server['VpcId'] != driver['VpcId']:
        raise ValueError('Server and driver VPCs differ')
    profile_name = server['IamInstanceProfile']['Arn'].split('/')[-1]
    profile = client('iam').get_instance_profile(InstanceProfileName=profile_name)['InstanceProfile']
    if [role['RoleName'] for role in profile['Roles']] != [original['resources']['EC2Role']]:
        raise ValueError('Server profile role differs from the owned foundation')
    image = ec2.describe_images(ImageIds=[server['ImageId']])['Images']
    if len(image) != 1 or image[0]['State'] != 'available' or image[0]['Architecture'] != 'x86_64':
        raise ValueError('The recorded server AMI is unavailable')
    kind = server['InstanceType']
    capacities = ec2.describe_instance_types(InstanceTypes=[kind])['InstanceTypes'][0]
    vcpus = capacities['VCpuInfo']['DefaultVCpus']
    if vcpus != 2 or capacities['MemoryInfo']['SizeInMiB'] != 8192:
        raise ValueError('Expected the existing two-vCPU/8-GiB worker type')
    zone = server['Placement']['AvailabilityZone']
    offered = bool(ec2.describe_instance_type_offerings(LocationType='availability-zone', Filters=[
        {'Name':'location','Values':[zone]}, {'Name':'instance-type','Values':[kind]}])['InstanceTypeOfferings'])
    routed = public_route(ec2, server['SubnetId'], server['VpcId'])
    active = [i for page in ec2.get_paginator('describe_instances').paginate(Filters=[
        {'Name':'instance-state-name','Values':['pending','running']}])
        for reservation in page['Reservations'] for i in reservation['Instances']]
    cpus = {}
    types = sorted({i['InstanceType'] for i in active})
    for offset in range(0, len(types), 100):
        for item in ec2.describe_instance_types(InstanceTypes=types[offset:offset+100])['InstanceTypes']:
            cpus[item['InstanceType']] = item['VCpuInfo']['DefaultVCpus']
    used = sum(cpus[i['InstanceType']] for i in active)
    quota, quota_error = None, None
    try:
        quota = float(client('service-quotas').get_service_quota(ServiceCode='ec2', QuotaCode='L-1216C47A')['Quota']['Value'])
    except Exception as error:
        quota_error = getattr(error, 'response', {}).get('Error', {}).get('Code', type(error).__name__)
    needed = (workers - 1) * vcpus
    archive = Path(cache) / '710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
    package_sha = hashlib.sha256(archive.read_bytes()).hexdigest()
    live = client('lambda').get_function_configuration(FunctionName=original['function'])
    if (live['CodeSha256'] != base64.b64encode(bytes.fromhex(package_sha)).decode()
            or live['MemorySize'] != original['settings']['memory']):
        raise ValueError('Cached package differs from the current Lambda/allocation')
    with ZipFile(archive) as bundle:
        if b'run_stage' not in bundle.read('function/function.py'):
            raise ValueError('Cached package has no native stage support')
    for item in original['input_objects']:
        head = client('s3').head_object(Bucket=original['input']['bucket']['bucket'], Key=item['key'])
        if head['ContentLength'] != item['bytes'] or head['ETag'] != item['etag']:
            raise ValueError('SF10 input changed')
        if item.get('version_id') and head.get('VersionId') != item['version_id']:
            raise ValueError('SF10 input version changed')
    expected, references = expected_answers(original)
    plan = {'checked_at': datetime.now(timezone.utc).isoformat(), 'owner': owner,
            'stack_name': 'sebs-sql-ec2-' + owner[:12], 'region': original['region'], 'account': original['account'],
            'foundation_dir': str(foundation), 'foundation_stack_id': original['stack_id'],
            'artifact_bucket': original['artifact_bucket'], 'server_id': server['InstanceId'],
            'server_ip': server['PrivateIpAddress'], 'driver_id': driver['InstanceId'],
            'server_group': original['resources']['ServerGroup'], 'driver_group': original['resources']['DriverGroup'],
            'role_name': original['resources']['EC2Role'], 'instance_profile': profile_name,
            'secret_id': original['resources']['ServiceSecret'], 'ami': server['ImageId'], 'root_device': image[0]['RootDeviceName'],
            'instance_type': kind, 'vcpus_per_worker': vcpus, 'host_memory_mib': 8192,
            'subnet_id': server['SubnetId'], 'vpc_id': server['VpcId'], 'zone': zone,
            'max_workers': workers, 'worker_counts': counts, 'new_vms': workers - 1,
            'package_sha256': package_sha, 'lambda_code_sha256': live['CodeSha256'],
            'container_image': original['container_image'], 'allocation': original['settings'],
            'input': original['input'], 'input_objects': original['input_objects'],
            'stage_prefix': 'sql-parallel-ec2/' + owner, 'port': 8081,
            'expected': expected, 'reference_sources': references,
            'cleanup_order': 'Delete the cluster stack and its stage service before deleting the shared foundation.',
            'notes': ['One task per VM; native SQL stage plans and S3 intermediates match the Lambda experiment.',
                      'Two EC2 vCPUs do not establish equal Lambda CPU capacity.',
                      'The reused server has prior history; input-cache equivalence is not established.']}
    checks = {'instance_type_offered': offered, 'public_bootstrap_route': routed,
              'regional_vcpu_quota': quota, 'quota_error': quota_error,
              'conservative_active_vcpus': used, 'additional_vcpus': needed,
              'quota_headroom': quota is not None and used + needed <= quota,
              'capacity_reserved': False, 'resources_created': 0, 'benchmark_queries': 0}
    checks['ready_to_plan_launch'] = offered and routed and checks['quota_headroom']
    directory.mkdir(parents=True, exist_ok=True)
    frozen = directory / 'package.zip'
    if frozen.exists() and hashlib.sha256(frozen.read_bytes()).hexdigest() != package_sha:
        raise ValueError('Frozen cluster package differs; preserve the existing plan')
    if not frozen.exists(): shutil.copy2(archive, frozen)
    document = template(plan)
    save(directory / 'plan.json', plan)
    save(directory / 'template.json', document)
    save(directory / 'preflight.json', checks)
    print('Query workers:', workers, '; reused server:', server['InstanceId'], '; new VMs:', workers - 1)
    print('Worker type:', kind, '; zone:', zone, '; counts:', counts)
    print('Native package and SF10 objects: verified; stage port: 8081, private driver access only')
    print(json.dumps(checks, indent=2))
    print('Saved:', directory / 'plan.json', directory / 'template.json', directory / 'preflight.json')
    print('Read-only AWS preflight; no VMs, IAM policies or network rules created; no SQL submitted.')
    return plan, checks


def canonical_sha(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def cluster_context(directory, session=None):
    directory = Path(directory)
    plan = read(directory / 'plan.json')
    _, original, client = live_context(Path(plan['foundation_dir']), session)
    expected = {'account': original['account'], 'region': original['region'],
                'foundation_stack_id': original['stack_id'], 'server_id': original['resources']['Server'],
                'driver_id': original['resources']['Driver'], 'role_name': original['resources']['EC2Role'],
                'server_group': original['resources']['ServerGroup'], 'driver_group': original['resources']['DriverGroup']}
    if any(plan.get(key) != value for key, value in expected.items()):
        raise ValueError('Cluster plan differs from the owned foundation')
    worker_counts(plan['max_workers'])
    if plan['new_vms'] != plan['max_workers'] - 1:
        raise ValueError('Unexpected number of new VMs')
    return directory, plan, client


def quota_snapshot(client, additional_vcpus):
    ec2 = client('ec2')
    active = [i for page in ec2.get_paginator('describe_instances').paginate(Filters=[
        {'Name': 'instance-state-name', 'Values': ['pending', 'running']}])
        for reservation in page['Reservations'] for i in reservation['Instances']]
    types = sorted({i['InstanceType'] for i in active})
    cpus = {}
    for offset in range(0, len(types), 100):
        for item in ec2.describe_instance_types(InstanceTypes=types[offset:offset+100])['InstanceTypes']:
            cpus[item['InstanceType']] = item['VCpuInfo']['DefaultVCpus']
    used = sum(cpus[i['InstanceType']] for i in active)
    quota, error = None, None
    try:
        quota = float(client('service-quotas').get_service_quota(
            ServiceCode='ec2', QuotaCode='L-1216C47A')['Quota']['Value'])
    except Exception as exception:
        error = getattr(exception, 'response', {}).get('Error', {}).get('Code', type(exception).__name__)
    return {'regional_vcpu_quota': quota, 'quota_error': error, 'conservative_active_vcpus': used,
            'additional_vcpus': additional_vcpus, 'quota_headroom': quota is not None and used + additional_vcpus <= quota}


def owned_stack(cf, plan):
    try:
        stacks = cf.describe_stacks(StackName=plan['stack_name'])['Stacks']
    except Exception as error:
        details = getattr(error, 'response', {}).get('Error', {})
        if details.get('Code') == 'ValidationError' and 'does not exist' in details.get('Message', ''):
            return None
        raise
    if len(stacks) != 1: raise ValueError('Unexpected stack lookup result')
    stack = stacks[0]
    if {t['Key']: t['Value'] for t in stack.get('Tags', [])}.get('sebs.sql.cluster.owner') != plan['owner']:
        raise ValueError('Cluster stack ownership differs')
    document = cf.get_template(StackName=stack['StackId'], TemplateStage='Original')['TemplateBody']
    if isinstance(document, str): document = json.loads(document)
    if canonical_sha(document) != canonical_sha(template(plan)):
        raise ValueError('Remote cluster template differs; do not modify/recreate automatically')
    return stack


def prelaunch_checks(directory, plan, client):
    require_idle(Path(plan['foundation_dir']), client)
    frozen = directory / 'package.zip'
    if hashlib.sha256(frozen.read_bytes()).hexdigest() != plan['package_sha256']:
        raise ValueError('Frozen native package changed')
    ec2 = client('ec2')
    reservations = ec2.describe_instances(InstanceIds=[plan['server_id'], plan['driver_id']])['Reservations']
    instances = {i['InstanceId']: i for r in reservations for i in r['Instances']}
    for key, group in [('server_id', 'server_group'), ('driver_id', 'driver_group')]:
        item = instances[plan[key]]
        if (item['State']['Name'] != 'running' or item['Architecture'] != 'x86_64'
                or item['VpcId'] != plan['vpc_id']
                or plan[group] not in [g['GroupId'] for g in item['SecurityGroups']]):
            raise ValueError('Existing server/driver is not ready or its network differs')
    server = instances[plan['server_id']]
    if (server['InstanceType'] != plan['instance_type'] or server['PrivateIpAddress'] != plan['server_ip']
            or server['IamInstanceProfile']['Arn'].split('/')[-1] != plan['instance_profile']):
        raise ValueError('Existing worker 1 allocation or profile differs')
    image = ec2.describe_images(ImageIds=[plan['ami']])['Images']
    if len(image) != 1 or image[0]['State'] != 'available': raise ValueError('Planned AMI is unavailable')
    offered = ec2.describe_instance_type_offerings(LocationType='availability-zone', Filters=[
        {'Name': 'location', 'Values': [plan['zone']]}, {'Name': 'instance-type', 'Values': [plan['instance_type']]}])['InstanceTypeOfferings']
    if not offered or not public_route(ec2, plan['subnet_id'], plan['vpc_id']):
        raise ValueError('Instance offering or bootstrap route is unavailable')
    profile = client('iam').get_instance_profile(InstanceProfileName=plan['instance_profile'])['InstanceProfile']
    if [r['RoleName'] for r in profile['Roles']] != [plan['role_name']]:
        raise ValueError('Instance profile role changed')
    budget = quota_snapshot(client, plan['new_vms'] * plan['vcpus_per_worker'])
    save(directory / 'launch-checks.json', budget)
    if not budget['quota_headroom']: raise ValueError('Fresh vCPU quota headroom is unavailable; inspect launch-checks.json')
    client('cloudformation').validate_template(TemplateBody=json.dumps(template(plan)))
    return budget


def launch(directory, session=None):
    directory, plan, client = cluster_context(directory, session)
    receipt = directory / 'deployment.json'
    if receipt.exists():
        print('Provisioning already recorded. Use status; no duplicate request submitted.')
        return read(receipt)
    if not read(directory / 'preflight.json')['ready_to_plan_launch']:
        raise ValueError('Preflight is not ready')
    document = read(directory / 'template.json')
    if canonical_sha(document) != canonical_sha(template(plan)):
        raise ValueError('Saved template differs from the reviewed plan')
    cf = client('cloudformation')
    stack = owned_stack(cf, plan)
    if stack is not None:
        result = {'state': 'existing', 'stack_id': stack['StackId'], 'owner': plan['owner'],
                  'template_sha256': canonical_sha(document)}
        save(receipt, result)
        print('Matching owned cluster already exists:', stack['StackStatus'], '; use status.')
        return result
    prelaunch_checks(directory, plan, client)
    intent = {'state': 'submitting', 'owner': plan['owner'], 'template_sha256': canonical_sha(document),
              'submitted_at': datetime.now(timezone.utc).isoformat(), 'client_request_token': plan['owner'] + '-launch'}
    # An ambiguous create response must not silently resubmit. CloudFormation also receives a stable token.
    with receipt.open('x') as stream: json.dump(intent, stream, indent=2)
    print('Requesting', plan['new_vms'], 'new', plan['instance_type'], 'VMs and scoped stage access; AWS charges apply.', flush=True)
    response = cf.create_stack(StackName=plan['stack_name'], TemplateBody=json.dumps(document),
        Capabilities=['CAPABILITY_NAMED_IAM'], ClientRequestToken=intent['client_request_token'],
        Tags=[{'Key': 'sebs.sql.cluster.owner', 'Value': plan['owner']}])
    intent.update(state='submitted', stack_id=response['StackId'])
    save(receipt, intent)
    print('Cluster provisioning submitted:', response['StackId'])
    print('Use status for CloudFormation, SSM and bootstrap readiness. No SQL or stage service installation submitted.')
    return intent


def check_bootstrap(directory, plan, client, ids):
    import time
    receipt = directory / 'bootstrap-probes.json'
    if receipt.exists():
        previous = read(receipt)
        results = {}
        for instance_id in ids:
            try:
                result = client('ssm').get_command_invocation(CommandId=previous['command_id'], InstanceId=instance_id)
                results[instance_id] = {'status': result['Status'],
                    'ready': result['Status'] == 'Success' and 'BOOTSTRAP_READY' in result.get('StandardOutputContent', '').splitlines()}
            except Exception as error:
                if getattr(error, 'response', {}).get('Error', {}).get('Code') != 'InvocationDoesNotExist': raise
                results[instance_id] = {'status': 'Pending', 'ready': False}
        all_ready = all(item['ready'] for item in results.values())
        save(directory / 'bootstrap-status.json', {'all_ready': all_ready, 'instances': results,
                                                  'command_id': previous['command_id']})
        for index, instance_id in enumerate(ids, 1):
            item = results[instance_id]
            print('Worker', index, 'bootstrap:', 'READY' if item['ready'] else item['status'] + '/not-ready')
        if all_ready:
            print('All workers bootstrapped. Stage applications are installed separately; no SQL submitted.')
            return
        if (any(item['status'] in ('Pending', 'InProgress', 'Delayed') for item in results.values())
                or time.time() - previous['submitted_unix'] < 30):
            print('Bootstrap checks pending; run status again in approximately 30 seconds.')
            return
    script = (
        'if { test -f /opt/sebs-overhead/cluster-bootstrap.complete || test -f /opt/sebs-parallel/package.complete; } '
        '&& test -x /opt/sebs-overhead/control/bin/python && docker image inspect ' + shlex.quote(plan['container_image']) +
        ' >/dev/null 2>&1; then echo BOOTSTRAP_READY; else echo BOOTSTRAP_NOT_READY; '
        'tail -n 12 /var/log/sebs-sql-cluster-bootstrap.log 2>/dev/null || true; fi'
    )
    response = client('ssm').send_command(InstanceIds=ids, DocumentName='AWS-RunShellScript',
        Parameters={'commands': [script], 'executionTimeout': ['60']}, MaxConcurrency=str(len(ids)), MaxErrors=str(len(ids)))
    record = {'command_id': response['Command']['CommandId'], 'submitted_unix': time.time(), 'instances': ids}
    history = directory / 'bootstrap-probe-history'; history.mkdir(exist_ok=True)
    save(history / (record['command_id'] + '.json'), record)
    save(receipt, record)
    print('Read-only bootstrap probes submitted. Run status again in approximately 30 seconds; no SQL submitted.')


def status(directory, session=None):
    directory, plan, client = cluster_context(directory, session)
    cf = client('cloudformation')
    stack = owned_stack(cf, plan)
    if stack is None:
        print('Cluster stack not found.', 'A prior submission is recorded; inspect before resubmitting.'
              if (directory / 'deployment.json').exists() else 'No provisioning recorded.')
        return
    outputs = {item['OutputKey']: item['OutputValue'] for item in stack.get('Outputs', [])}
    save(directory / 'cloud-status.json', {'stack_id': stack['StackId'], 'state': stack['StackStatus'], 'outputs': outputs})
    print('Cluster:', stack['StackStatus'])
    if stack['StackStatus'] != 'CREATE_COMPLETE':
        if 'FAILED' in stack['StackStatus'] or 'ROLLBACK' in stack['StackStatus']:
            events = [{key: event.get(key) for key in ['LogicalResourceId', 'ResourceStatus', 'ResourceStatusReason']}
                      for event in cf.describe_stack_events(StackName=stack['StackId'])['StackEvents']
                      if 'FAILED' in event['ResourceStatus']]
            save(directory / 'provision-failures.json', events)
            for event in events: print(json.dumps(event))
        print('Wait for CREATE_COMPLETE before stage installation. No SQL submitted.')
        return
    ids = [outputs['Worker' + str(index) + 'Id'] for index in range(1, plan['max_workers'] + 1)]
    if len(set(ids)) != plan['max_workers'] or ids[0] != plan['server_id']:
        raise ValueError('Unexpected worker identities')
    ssm = client('ssm').describe_instance_information(Filters=[{'Key': 'InstanceIds', 'Values': ids}])['InstanceInformationList']
    online = {item['InstanceId']: item['PingStatus'] for item in ssm}
    for index, instance_id in enumerate(ids, 1): print('Worker', index, instance_id, 'SSM:', online.get(instance_id, 'not-online-yet'))
    if not all(online.get(instance_id) == 'Online' for instance_id in ids):
        print('Wait for all SSM agents to be Online. No SQL submitted.'); return
    check_bootstrap(directory, plan, client, ids)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['preflight', 'launch', 'status', 'install', 'install-status', 'smoke', 'start', 'run-status', 'collect', 'summarize'])
    parser.add_argument('--foundation-dir', type=Path, default=Path('results/sql-parallel-aws-ec2'))
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-parallel-aws-ec2-cluster'))
    parser.add_argument('--cache', type=Path, default=Path('cache-sql-parallel-aws'))
    parser.add_argument('--max-workers', type=int, default=8)
    parser.add_argument('--run-id')
    parser.add_argument('--workers',type=int,nargs='+')
    parser.add_argument('--queries',nargs='+',default=['q6','q1','q12'])
    parser.add_argument('--repetitions',type=int,default=3)
    args = parser.parse_args()
    if args.command == 'preflight':
        preflight(args.foundation_dir, args.state_dir, args.cache, args.max_workers)
    elif args.command == 'launch':
        launch(args.state_dir)
    elif args.command == 'status':
        status(args.state_dir)
    elif args.command in ('install','install-status'):
        from evaluation.sql.parallel_ec2_cluster_install import install, install_status
        (install if args.command == 'install' else install_status)(args.state_dir)
    else:
        if not args.run_id:parser.error('Query run commands require --run-id')
        from evaluation.sql.parallel_ec2_cluster_replay import start,run_status,collect,summarize
        if args.command in ('smoke','start'):
            start(args.state_dir,args.run_id,'smoke' if args.command=='smoke' else 'main',args.queries,args.workers,args.repetitions)
        elif args.command=='run-status':run_status(args.state_dir,args.run_id)
        elif args.command=='collect':collect(args.state_dir,args.run_id)
        else:summarize(args.state_dir,args.run_id)


if __name__ == '__main__': main()

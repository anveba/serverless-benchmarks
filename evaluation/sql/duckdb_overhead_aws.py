"""Owned AWS deployment/status/cleanup for the DuckDB diagnostic study. No SQL."""
import argparse
import base64
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import time
from zipfile import ZipFile, ZIP_DEFLATED

from .duckdb_overhead import check_data, digest


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, default=str) + '\n')


def context(folder):
    import boto3
    from botocore.config import Config
    plan = json.loads((folder / 'deployment-plan.json').read_text())
    account = boto3.client('sts', region_name=plan['region']).get_caller_identity()['Account']
    if account != plan['account']: raise ValueError('AWS account differs from the frozen plan')
    client = boto3.client('cloudformation', region_name=plan['region'], config=Config(retries={'total_max_attempts': 1}))
    return plan, client, boto3.client('s3', region_name=plan['region'])


def stack_info(client, plan):
    from botocore.exceptions import ClientError
    try:
        stack = client.describe_stacks(StackName=plan['stack_name'])['Stacks'][0]
    except ClientError as error:
        if error.response['Error']['Code'] == 'ValidationError' and 'does not exist' in error.response['Error']['Message']:
            return None
        raise
    tags = {r['Key']: r['Value'] for r in stack.get('Tags', [])}
    if tags.get('sebs.diagnostic.owner') != plan['owner']:
        raise ValueError('Stack owner differs; no changes allowed')
    return stack


def foundation(plan):
    return {'AWSTemplateFormatVersion': '2010-09-09',
        'Description': 'Owned SeBS DuckDB overhead diagnostic; not PostgreSQL resources',
        'Resources': {'Bucket': {'Type': 'AWS::S3::Bucket', 'Properties': {
            'BucketName': plan['bucket'],
            'PublicAccessBlockConfiguration': {'BlockPublicAcls': True, 'IgnorePublicAcls': True,
                'BlockPublicPolicy': True, 'RestrictPublicBuckets': True},
            'BucketEncryption': {'ServerSideEncryptionConfiguration': [
                {'ServerSideEncryptionByDefault': {'SSEAlgorithm': 'AES256'}}]},
            'Tags': [{'Key': 'sebs.diagnostic.owner', 'Value': plan['owner']}]}}}}


def bootstrap(plan, artifact, role):
    config = {'region': plan['region'], 'role': role, 'bucket': plan['bucket'],
              'artifact_key': artifact['key'], 'artifact_sha256': artifact['sha256'],
              'image': artifact['image'], 'secret_id': '${SecretId}',
              'function_name': plan['function_name']}
    if role == 'driver': config['server_endpoint'] = 'http://${ServerIp}:8080'
    script = '''#!/bin/bash
set -euo pipefail
exec > /var/log/sebs-overhead-bootstrap.log 2>&1
export DEBIAN_FRONTEND=noninteractive HOME=/root
mkdir -p /opt/sebs-overhead
cat > /opt/sebs-overhead/config.json <<'CONFIG_JSON'
__CONFIG__
CONFIG_JSON
apt-get update
apt-get install -y docker.io python3-venv
systemctl enable --now docker
python3 -m venv /opt/sebs-overhead/control
/opt/sebs-overhead/control/bin/pip install boto3==1.43.123
/opt/sebs-overhead/control/bin/python - <<'DOWNLOAD'
import hashlib,json,time
from pathlib import Path
from zipfile import ZipFile
import boto3
root=Path('/opt/sebs-overhead');cfg=json.loads((root/'config.json').read_text())
archive=root/'deployment.zip'
for attempt in range(30):
    try:
        boto3.client('s3',region_name=cfg['region']).download_file(cfg['bucket'],cfg['artifact_key'],str(archive))
        break
    except Exception:
        if attempt==29: raise
        time.sleep(3)
assert hashlib.sha256(archive.read_bytes()).hexdigest()==cfg['artifact_sha256'],'Artifact hash differs'
package=root/'package';package.mkdir()
with ZipFile(archive) as z:
    assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist())
    z.extractall(package)
(root/'local').mkdir()
DOWNLOAD
IMAGE=__IMAGE__
docker pull --platform linux/amd64 "$IMAGE"
docker run --rm --platform linux/amd64 --network host \\
  --entrypoint /var/lang/bin/python -e PYTHONPATH=/var/task \\
  --mount type=bind,src=/opt/sebs-overhead/package,dst=/var/task,readonly \\
  -w /var/task "$IMAGE" -c 'import duckdb,sys; assert duckdb.__version__=="2.0.0"; print("RUNTIME_READY",sys.version,duckdb.__version__)'
__SERVER__
touch /opt/sebs-overhead/bootstrap.complete
echo BOOTSTRAP_READY
'''
    service = '''cat > /etc/systemd/system/sebs-overhead.service <<'UNIT'
[Unit]
Description=Private SeBS DuckDB diagnostic service
After=docker.service network-online.target
Requires=docker.service
[Service]
Restart=on-failure
RestartSec=5
ExecStartPre=-/usr/bin/docker rm -f sebs-duckdb-diagnostic
ExecStart=/usr/bin/docker run --rm --name sebs-duckdb-diagnostic --platform linux/amd64 --network host --memory 2048m --memory-swap 2048m --cpus 2 --entrypoint /var/lang/bin/python -e PYTHONPATH=/var/task -e AWS_DEFAULT_REGION=__REGION__ --mount type=bind,src=/opt/sebs-overhead/package,dst=/var/task,readonly --mount type=bind,src=/opt/sebs-overhead/config.json,dst=/opt/sebs-overhead/config.json,readonly --mount type=bind,src=/opt/sebs-overhead/local,dst=/tmp/sebs-overhead-data -w /var/task __IMAGE__ -m duckdb_overhead_runtime
ExecStop=/usr/bin/docker stop sebs-duckdb-diagnostic
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now sebs-overhead.service
'''
    service = service.replace('__REGION__', plan['region']).replace('__IMAGE__', artifact['image'])
    script = script.replace('__CONFIG__', json.dumps(config)).replace('__IMAGE__', artifact['image'])
    script = script.replace('__SERVER__', service if role == 'server' else '')
    mapping = {'SecretId': {'Ref': 'ServiceSecret'}}
    if role == 'driver': mapping['ServerIp'] = {'Fn::GetAtt': ['Server', 'PrivateIp']}
    return {'Fn::Base64': {'Fn::Sub': [script, mapping]}}


def template(plan, artifact, root_device):
    document = foundation(plan); resources = document['Resources']
    def trust(service):
        return {'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow',
            'Principal': {'Service': service}, 'Action': 'sts:AssumeRole'}]}
    bucket_arn = 'arn:aws:s3:::' + plan['bucket']
    function_arn = 'arn:aws:lambda:' + plan['region'] + ':' + plan['account'] + ':function:' + plan['function_name']
    resources['ServiceSecret'] = {'Type': 'AWS::SecretsManager::Secret', 'Properties': {
        'GenerateSecretString': {'PasswordLength': 48, 'ExcludePunctuation': True},
        'Tags': [{'Key': 'sebs.diagnostic.owner', 'Value': plan['owner']}]}}
    resources['LambdaRole'] = {'Type': 'AWS::IAM::Role', 'Properties': {
        'AssumeRolePolicyDocument': trust('lambda.amazonaws.com'),
        'ManagedPolicyArns': ['arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'],
        'Policies': [{'PolicyName': 'ReadDiagnosticInputs', 'PolicyDocument': {'Version': '2012-10-17',
            'Statement': [{'Effect': 'Allow', 'Action': 's3:GetObject', 'Resource': bucket_arn + '/inputs/*'}]}}]}}
    resources['EC2Role'] = {'Type': 'AWS::IAM::Role', 'Properties': {
        'AssumeRolePolicyDocument': trust('ec2.amazonaws.com'),
        'ManagedPolicyArns': ['arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore'],
        'Policies': [{'PolicyName': 'DiagnosticAccess', 'PolicyDocument': {'Version': '2012-10-17', 'Statement': [
            {'Effect': 'Allow', 'Action': 's3:GetObject', 'Resource': [bucket_arn + '/inputs/*', bucket_arn + '/artifacts/*']},
            {'Effect': 'Allow', 'Action': 's3:PutObject', 'Resource': bucket_arn + '/reports/*'},
            {'Effect': 'Allow', 'Action': ['lambda:InvokeFunction', 'lambda:GetFunctionConfiguration'], 'Resource': function_arn},
            {'Effect': 'Allow', 'Action': 'secretsmanager:GetSecretValue', 'Resource': {'Ref': 'ServiceSecret'}}]}}]}}
    resources['Profile'] = {'Type': 'AWS::IAM::InstanceProfile', 'Properties': {'Roles': [{'Ref': 'EC2Role'}]}}
    for name in ('ServerGroup', 'DriverGroup'):
        resources[name] = {'Type': 'AWS::EC2::SecurityGroup', 'Properties': {
            'GroupDescription': 'Owned diagnostic ' + name + '; no public inbound access',
            'VpcId': plan['preflight']['vpc_id'], 'SecurityGroupEgress': [
                {'IpProtocol': '-1', 'CidrIp': '0.0.0.0/0'}]}}
    resources['PrivateAccess'] = {'Type': 'AWS::EC2::SecurityGroupIngress', 'Properties': {
        'GroupId': {'Ref': 'ServerGroup'}, 'SourceSecurityGroupId': {'Ref': 'DriverGroup'},
        'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080}}
    resources['Logs'] = {'Type': 'AWS::Logs::LogGroup', 'Properties': {
        'LogGroupName': '/aws/lambda/' + plan['function_name'], 'RetentionInDays': 7}}
    resources['Function'] = {'Type': 'AWS::Lambda::Function', 'DependsOn': 'Logs', 'Properties': {
        'FunctionName': plan['function_name'], 'Runtime': 'python3.12', 'Architectures': ['x86_64'],
        'Handler': 'duckdb_overhead_runtime.handler', 'Role': {'Fn::GetAtt': ['LambdaRole', 'Arn']},
        'MemorySize': 2048, 'Timeout': 120, 'EphemeralStorage': {'Size': 2048},
        'Code': {'S3Bucket': {'Ref': 'Bucket'}, 'S3Key': artifact['key']}}}
    for logical, role in [('Server', 'server'), ('Driver', 'driver')]:
        resources[logical] = {'Type': 'AWS::EC2::Instance', 'Properties': {
            'ImageId': plan['preflight']['ami'], 'InstanceType': 'm7i-flex.large',
            'IamInstanceProfile': {'Ref': 'Profile'},
            'MetadataOptions': {'HttpTokens': 'required', 'HttpEndpoint': 'enabled', 'HttpPutResponseHopLimit': 2},
            'NetworkInterfaces': [{'DeviceIndex': '0', 'SubnetId': plan['preflight']['subnet_id'],
                'GroupSet': [{'Ref': 'ServerGroup' if role == 'server' else 'DriverGroup'}], 'AssociatePublicIpAddress': True}],
            'BlockDeviceMappings': [{'DeviceName': root_device, 'Ebs': {
                'VolumeSize': 30, 'VolumeType': 'gp3', 'DeleteOnTermination': True}}],
            'UserData': bootstrap(plan, artifact, role),
            'Tags': [{'Key': 'Name', 'Value': plan['stack_name'] + '-' + role},
                     {'Key': 'sebs.diagnostic.owner', 'Value': plan['owner']}]}}
    document['Outputs'] = {'ServerId': {'Value': {'Ref': 'Server'}}, 'DriverId': {'Value': {'Ref': 'Driver'}},
        'ServerIp': {'Value': {'Fn::GetAtt': ['Server', 'PrivateIp']}},
        'FunctionName': {'Value': {'Ref': 'Function'}}, 'BucketName': {'Value': {'Ref': 'Bucket'}}}
    return document


def deploy(folder):
    import boto3
    data = check_data(folder)
    built = json.loads((folder / 'build/build-status.json').read_text())
    if built['state'] != 'complete': raise ValueError('Artifact build is not complete')
    archive = Path(built['archive'])
    if digest(archive) != built['archive_sha256']: raise ValueError('Built ZIP changed')
    plan, cf, s3 = context(folder)
    if plan['input_manifest_sha256'] != digest(folder / 'local-data.json'): raise ValueError('Input manifest changed')
    if (folder / 'delete-request.json').exists(): raise ValueError('Deployment retired; preserve state and use a new study directory')
    artifact_path = folder / 'deployment-artifact.json'
    if artifact_path.exists():
        artifact = json.loads(artifact_path.read_text())
        if digest(Path(artifact['path'])) != artifact['sha256']: raise ValueError('Deployment ZIP changed')
    else:
        image = json.loads((folder / 'build/base-image.json').read_text())['RepoDigests']
        image = next((x for x in image if x.startswith('public.ecr.aws/lambda/python@sha256:')), None)
        if image is None: raise ValueError('Pinned public Python image digest missing')
        deployment = folder / 'deployment.zip'; shutil.copyfile(archive, deployment)
        adapter = Path(__file__).with_name('duckdb_overhead_runtime.py')
        with ZipFile(deployment, 'a', compression=ZIP_DEFLATED) as target:
            if 'duckdb_overhead_runtime.py' in target.namelist(): raise ValueError('Unexpected adapter already in base ZIP')
            target.write(adapter, 'duckdb_overhead_runtime.py')
        sha = digest(deployment)
        artifact = {'path': str(deployment.resolve()), 'sha256': sha, 'key': 'artifacts/' + sha + '.zip',
                    'image': image, 'adapter_sha256': digest(adapter), 'base_sha256': built['archive_sha256']}
        save(artifact_path, artifact)
    image = boto3.client('ec2', region_name=plan['region']).describe_images(ImageIds=[plan['preflight']['ami']])['Images'][0]
    document = template(plan, artifact, image['RootDeviceName'])
    save(folder / 'cloudformation-template.json', document)
    stack = stack_info(cf, plan)
    if stack is None:
        if (folder / 'foundation-submitted.json').exists():
            raise ValueError('Previous foundation submission unresolved; inspect CloudFormation before retrying')
        save(folder / 'foundation-submitted.json', {'owner': plan['owner'], 'recorded_before_api': True})
        cf.create_stack(StackName=plan['stack_name'], TemplateBody=json.dumps(foundation(plan)),
            ClientRequestToken=plan['owner'] + '-foundation',
            Tags=[{'Key': 'sebs.diagnostic.owner', 'Value': plan['owner']}])
        print('Creating owned artifact/input bucket through CloudFormation...', flush=True)
    deadline = time.monotonic() + 600
    while True:
        stack = stack_info(cf, plan)
        if stack is None: raise ValueError('Stack missing after recorded submission; inspect before retrying')
        state = stack['StackStatus']
        print('Stack:', state, flush=True)
        save(folder / 'stack.json', {'id': stack['StackId'], 'state': state})
        if state == 'CREATE_COMPLETE': break
        if state == 'UPDATE_COMPLETE':
            print('Deployment already complete; use status. No SQL submitted.'); return
        if state == 'UPDATE_IN_PROGRESS':
            print('Deployment already in progress; use status. No duplicate update submitted.'); return
        if state != 'CREATE_IN_PROGRESS' or time.monotonic() > deadline:
            raise RuntimeError('Inspect CloudFormation state before continuing: ' + state)
        time.sleep(10)
    tags = s3.get_bucket_tagging(Bucket=plan['bucket'])['TagSet']
    if {t['Key']: t['Value'] for t in tags}.get('sebs.diagnostic.owner') != plan['owner']:
        raise ValueError('Bucket ownership differs')
    print('Uploading verified package and 20 SF1 objects...', flush=True)
    s3.upload_file(artifact['path'], plan['bucket'], artifact['key'], ExtraArgs={'Metadata': {'sha256': artifact['sha256']}})
    for item in data['files']:
        key = 'inputs/sf1/' + item['table'] + '/' + item['name']
        s3.upload_file(item['path'], plan['bucket'], key, ExtraArgs={'Metadata': {'sha256': item['sha256']}})
    update = folder / 'compute-submitted.json'
    if update.exists(): raise ValueError('Compute update already recorded; inspect stack events instead of resubmitting')
    save(update, {'template_sha256': digest(folder / 'cloudformation-template.json'), 'recorded_before_api': True})
    print('Requesting two m7i-flex.large VMs, Lambda and supporting resources; AWS usage/charges apply.', flush=True)
    cf.update_stack(StackName=stack['StackId'], TemplateBody=json.dumps(document),
        Capabilities=['CAPABILITY_IAM'], ClientRequestToken=plan['owner'] + '-compute')
    print('Deployment submitted. Use status for CloudFormation, SSM and bootstrap readiness. No SQL submitted.')


def status(folder):
    import boto3
    plan, cf, s3 = context(folder); stack = stack_info(cf, plan)
    if stack is None: print('Stack absent.'); return
    print('Stack:', stack['StackStatus'])
    outputs = {x['OutputKey']: x['OutputValue'] for x in stack.get('Outputs', [])}
    save(folder / 'cloud-status.json', {'checked_at': datetime.now(timezone.utc).isoformat(),
        'state': stack['StackStatus'], 'outputs': outputs})
    if stack['StackStatus'] != 'UPDATE_COMPLETE':
        events = cf.describe_stack_events(StackName=stack['StackId'])['StackEvents']
        for event in events[:8]: print(event['LogicalResourceId'], event['ResourceStatus'], event.get('ResourceStatusReason', ''))
        return
    ssm = boto3.client('ssm', region_name=plan['region'])
    for role in ('Server', 'Driver'):
        instance = outputs[role + 'Id']
        items = ssm.describe_instance_information(Filters=[{'Key': 'InstanceIds', 'Values': [instance]}])['InstanceInformationList']
        print(role, instance, 'SSM:', items[0]['PingStatus'] if items else 'not online yet')
    function = boto3.client('lambda', region_name=plan['region']).get_function_configuration(FunctionName=plan['function_name'])
    print('Lambda allocation:', function['MemorySize'], 'MiB;', function['State'], function['LastUpdateStatus'])
    print('Bootstrap readiness is checked separately after both SSM agents are online. No SQL submitted.')


def memory(folder, memory_mib):
    import boto3
    if memory_mib not in (2048, 3008): raise ValueError('Use the 2048 baseline or 3008 allocation treatment')
    for settings in (folder / 'runs').glob('*/settings.json'):
        outcome = settings.parent / 'collected/status.json'
        if not outcome.exists() or json.loads(outcome.read_text()).get('state') != 'complete':
            raise ValueError('Collect and inspect every recorded run before changing allocation')
    plan, cf, s3 = context(folder); stack = stack_info(cf, plan)
    if stack is None or stack['StackStatus'] != 'UPDATE_COMPLETE':
        raise ValueError('Wait for UPDATE_COMPLETE before an allocation change')
    live = boto3.client('lambda', region_name=plan['region']).get_function_configuration(FunctionName=plan['function_name'])
    artifact = json.loads((folder / 'deployment-artifact.json').read_text())
    if live['CodeSha256'] != base64.b64encode(bytes.fromhex(artifact['sha256'])).decode():
        raise ValueError('Live code differs from the frozen diagnostic artifact')
    if live['State'] != 'Active' or live['LastUpdateStatus'] != 'Successful':
        raise ValueError('Wait for the current function update')
    original = cf.get_template(StackName=stack['StackId'], TemplateStage='Original')['TemplateBody']
    if isinstance(original, str): original = json.loads(original)
    if original['Resources']['Function']['Properties']['MemorySize'] != live['MemorySize']:
        raise ValueError('CloudFormation and live allocation differ; inspect drift first')
    if live['MemorySize'] == memory_mib:
        print('Lambda allocation already', memory_mib, 'MiB. No update or SQL submitted.'); return
    document = json.loads(json.dumps(original))
    document['Resources']['Function']['Properties']['MemorySize'] = memory_mib
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory = folder / 'allocation-treatments' / stamp
    save(directory / 'before-template.json', original)
    save(directory / 'after-template.json', document)
    save(directory / 'request.json', {'recorded_before_api': True, 'before_mib': live['MemorySize'],
        'after_mib': memory_mib, 'code_sha256': live['CodeSha256'],
        'scope': 'Only CloudFormation Function.MemorySize changes; core DuckDB budget stays 1536MB; no queries.'})
    # Require a fresh runtime/source check before any new measured job.
    readiness = folder / 'readiness/latest.json'
    if readiness.exists():
        previous = json.loads(readiness.read_text()); save(directory / 'previous-readiness.json', previous)
        save(readiness, {**previous, 'all_ready': False, 'reason': 'Allocation treatment requires fresh readiness'})
    print('Requesting Lambda allocation', live['MemorySize'], '->', memory_mib,
          'MiB. CPU/network allocation and per-second price can change; DuckDB query budget stays 1536MB.', flush=True)
    cf.update_stack(StackName=stack['StackId'], TemplateBody=json.dumps(document),
        Capabilities=['CAPABILITY_IAM'], ClientRequestToken=plan['owner'] + '-memory-' + stamp)
    print('Allocation update submitted. Use status, then ready. No SQL submitted; existing VMs/data/code retained.')


READY = r'''
import base64,json,subprocess,time,urllib.request
from pathlib import Path
import boto3
from botocore.config import Config
expected=__EXPECTED__
root=Path('/opt/sebs-overhead');cfg=json.loads((root/'config.json').read_text())
if not (root/'bootstrap.complete').exists():
    print('BOOTSTRAP_NOT_READY',cfg['role'],flush=True)
    path=Path('/var/log/sebs-overhead-bootstrap.log')
    if path.exists(): print('\n'.join(path.read_text(errors='replace').splitlines()[-25:]))
    raise SystemExit(0)
command=['docker','run','--rm','--platform','linux/amd64','--network','host',
    '--entrypoint','/var/lang/bin/python','-e','PYTHONPATH=/var/task',
    '--mount','type=bind,src=/opt/sebs-overhead/package,dst=/var/task,readonly',
    '-w','/var/task',cfg['image'],'-c',
    'import json,duckdb_overhead_runtime as r; print(json.dumps(r.runtime()))']
local=json.loads(subprocess.check_output(command,text=True))
def check(runtime):
    assert runtime['python'].split()[0]==expected['python'],'Python version differs'
    assert runtime['duckdb']=='2.0.0','DuckDB version differs'
    assert runtime['boto3']==expected['boto3'],'AWS SDK version differs'
    assert runtime['source_sha256']==expected['sources'],'Core source hashes differ'
    if expected.get('native_files') is not None:assert runtime.get('native_files')==expected['native_files'],'Native calibration files differ'
    assert runtime['manifest_sha256']==expected['manifest_sha256'],'Input manifest differs'
    assert runtime.get('adapter_sha256')==expected['adapter_sha256'],'Runtime adapter differs'
check(local)
region=cfg['region']
token=boto3.client('secretsmanager',region_name=region).get_secret_value(SecretId=cfg['secret_id'])['SecretString']
endpoint=cfg.get('server_endpoint','http://127.0.0.1:8080')
for attempt in range(10):
    try:
        request=urllib.request.Request(endpoint+'/health',headers={'Authorization':'Bearer '+token})
        with urllib.request.urlopen(request,timeout=10) as response:health=json.load(response)
        break
    except Exception:
        if attempt==9:raise
        time.sleep(2)
assert health['status']=='ok'
check(health['runtime'])
manifest=json.loads((root/'package/manifest.json').read_text())
s3=boto3.client('s3',region_name=region)
for item in manifest['files']:
    head=s3.head_object(Bucket=cfg['bucket'],Key=item['key'])
    assert head['ContentLength']==item['bytes'],'S3 input size differs'
    assert head.get('Metadata',{}).get('sha256')==item['sha256'],'S3 input hash metadata differs'
report={'status':'READY','role':cfg['role'],'local_runtime':local,'service_health':health,
    'input_objects_verified':len(manifest['files']),'benchmark_queries':0}
if cfg['role']=='driver':
    lam=boto3.client('lambda',region_name=region,config=Config(retries={'total_max_attempts':1},read_timeout=180))
    configuration=lam.get_function_configuration(FunctionName=cfg['function_name'])
    assert configuration['State']=='Active' and configuration['LastUpdateStatus']=='Successful'
    assert configuration['CodeSha256']==expected['function_sha256'],'Lambda ZIP differs'
    assert configuration['MemorySize']==expected['memory_mib'] and configuration['Runtime']=='python3.12'
    response=lam.invoke(FunctionName=cfg['function_name'],InvocationType='RequestResponse',
        LogType='Tail',Payload=json.dumps({'query':'noop'}).encode())
    body=json.load(response['Payload'])
    assert not response.get('FunctionError'),'Lambda noop failed'
    assert body['result']['ok'] and body['query']=='noop'
    check(body['runtime'])
    report.update(lambda_noop=body,lambda_report=base64.b64decode(response.get('LogResult','')).decode(),
        lambda_configuration={k:configuration.get(k) for k in ('FunctionName','Runtime','Architectures','MemorySize','CodeSha256')})
key=expected['report_prefix']+cfg['role']+'.json'
s3.put_object(Bucket=cfg['bucket'],Key=key,Body=json.dumps(report,indent=2).encode(),ContentType='application/json')
print(json.dumps({'status':'READY','role':cfg['role'],'python':local['python'].split()[0],
    'duckdb':local['duckdb'],'source_and_input_hashes_match':True,'private_service':'OK',
    'input_objects_verified':len(manifest['files']),'lambda_noop':'OK' if cfg['role']=='driver' else 'checked by driver',
    'benchmark_queries':0}),flush=True)
'''


def ready(folder):
    import boto3
    plan, cf, s3 = context(folder); stack = stack_info(cf, plan)
    if stack is None or stack['StackStatus'] != 'UPDATE_COMPLETE':
        raise ValueError('Wait for UPDATE_COMPLETE before checking bootstrap')
    outputs = {x['OutputKey']: x['OutputValue'] for x in stack['Outputs']}
    built = json.loads((folder / 'build/build-status.json').read_text())
    artifact = json.loads((folder / 'deployment-artifact.json').read_text())
    memory_mib = boto3.client('lambda', region_name=plan['region']).get_function_configuration(
        FunctionName=plan['function_name'])['MemorySize']
    if memory_mib not in (2048, 3008): raise ValueError('Unexpected diagnostic allocation')
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    expected = {'native_files':artifact.get('native_calibration',{}).get('files'),'python': built['runtime']['python'].split()[0], 'boto3': built['runtime']['packages']['boto3'], 'sources': artifact.get('sources', built['sources']),
        'manifest_sha256': built['manifest_sha256'], 'adapter_sha256': artifact['adapter_sha256'], 'memory_mib': memory_mib, 'report_prefix': 'reports/readiness/' + stamp + '/',
        'function_sha256': base64.b64encode(bytes.fromhex(artifact['sha256'])).decode()}
    script = "/opt/sebs-overhead/control/bin/python - <<'READY_CHECK'\n" + READY.replace('__EXPECTED__', repr(expected)) + '\nREADY_CHECK\n'
    ssm = boto3.client('ssm', region_name=plan['region'])
    response = ssm.send_command(InstanceIds=[outputs['ServerId'], outputs['DriverId']],
        DocumentName='AWS-RunShellScript', Parameters={'commands': [script], 'executionTimeout': ['180']}, TimeoutSeconds=180)
    command = response['Command']['CommandId']; directory = folder / 'readiness' / stamp
    save(directory / 'command.json', {'command_id': command, 'expected': expected})
    print('Readiness command:', command, flush=True)
    deadline = time.monotonic() + 210
    pending = {'server': outputs['ServerId'], 'driver': outputs['DriverId']}
    while pending and time.monotonic() < deadline:
        for role, instance in list(pending.items()):
            try:
                item = ssm.get_command_invocation(CommandId=command, InstanceId=instance)
            except ssm.exceptions.InvocationDoesNotExist:
                continue
            if item['Status'] in ('Pending', 'InProgress', 'Delayed'): continue
            save(directory / (role + '-ssm.json'), item)
            print(role + ':', item['Status'], '\n' + item.get('StandardOutputContent', ''),
                  item.get('StandardErrorContent', ''), flush=True)
            if item['Status'] == 'Success' and '"status": "READY"' in item.get('StandardOutputContent', ''):
                obj = s3.get_object(Bucket=plan['bucket'], Key=expected['report_prefix'] + role + '.json')
                save(directory / (role + '.json'), json.load(obj['Body']))
            del pending[role]
        if pending: time.sleep(3)
    all_ready = all((directory / (role + '.json')).exists() for role in ('server', 'driver'))
    save(folder / 'readiness/latest.json', {'all_ready': all_ready, 'directory': str(directory.resolve()),
        'command_id': command, 'pending_roles': list(pending), 'benchmark_queries': 0})
    print('Both applications ready:', all_ready)
    if pending: print('Readiness still running; inspect saved command ID rather than starting SQL.')
    print('Readiness evidence saved:', directory, '\nNo benchmark SQL executed. Readiness includes a Lambda noop probe when the driver is ready.')


def cleanup(folder, apply=False):
    plan, cf, s3 = context(folder); stack = stack_info(cf, plan)
    if stack is None: print('Stack absent.'); return
    print('Owned stack:', stack['StackName'], stack['StackStatus'])
    for page in cf.get_paginator('list_stack_resources').paginate(StackName=stack['StackId']):
        for row in page['StackResourceSummaries']: print(row['ResourceType'], row.get('PhysicalResourceId'))
    if not apply: print('Preview only. --apply empties the owned bucket and deletes the stack.'); return
    if stack['StackStatus'].endswith('_IN_PROGRESS'): raise ValueError('Stack operation in progress; inspect status first')
    tags = s3.get_bucket_tagging(Bucket=plan['bucket'])['TagSet']
    if {t['Key']: t['Value'] for t in tags}.get('sebs.diagnostic.owner') != plan['owner']:
        raise ValueError('Bucket ownership differs')
    save(folder / 'delete-request.json', {'requested_at': datetime.now(timezone.utc).isoformat(),
        'stack_id': stack['StackId'], 'preserve_local_results': True})
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=plan['bucket']):
        objects = [{'Key': x['Key']} for x in page.get('Contents', [])]
        if objects:
            response = s3.delete_objects(Bucket=plan['bucket'], Delete={'Objects': objects})
            if response.get('Errors'): raise RuntimeError('Some bucket objects could not be deleted')
    cf.delete_stack(StackName=stack['StackId'], ClientRequestToken=plan['owner'] + '-delete')
    print('Deletion requested; poll status and preserve local results. No SQL submitted.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['deploy', 'status', 'ready', 'memory', 'cleanup'])
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-aws-overhead'))
    parser.add_argument('--apply', action='store_true', help='Delete owned resources for cleanup only')
    parser.add_argument('--memory-mib', type=int, choices=[2048, 3008])
    args = parser.parse_args()
    if args.command == 'deploy': deploy(args.state_dir)
    elif args.command == 'status': status(args.state_dir)
    elif args.command == 'ready': ready(args.state_dir)
    elif args.command == 'memory':
        if args.memory_mib is None: parser.error('--memory-mib is required for memory')
        memory(args.state_dir, args.memory_mib)
    else: cleanup(args.state_dir, args.apply)


if __name__ == '__main__': main()

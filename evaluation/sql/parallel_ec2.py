"""Prepare the native parallel-SQL EC2 comparison. Preflight is read-only in AWS."""
import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import shlex
import inspect
from zipfile import ZipFile
from pathlib import Path


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def comparison_input(directories):
    identity, sources, names = None, [], set()
    settings = None
    for directory in directories:
        directory = Path(directory)
        state = read(directory / 'status.json')
        if state['state'] != 'complete' or state['completed'] != state['total']:
            raise ValueError('Use a complete Lambda study, not the failed 16-worker suite')
        trace = read(directory / 'trace.json')
        current = {key: trace['input'][key] for key in ['bucket', 'tables', 'scale_factor', 'access_mode']}
        if current['scale_factor'] != 10 or current['access_mode'] != 'httpfs':
            raise ValueError('This baseline is for the recorded SF10/httpfs study')
        if identity is not None and current != identity:
            raise ValueError('Lambda studies reference different input objects')
        identity = current
        selected = {key: trace['settings'][key] for key in ['memory', 'threads', 'duckdb-memory-mb', 'profile']}
        if settings is not None and settings != selected:
            raise ValueError('Lambda studies have different execution settings')
        settings = selected
        native_path = directory / 'invocations-processed.json'
        if not native_path.exists():
            native_path = directory / 'invocations.json'
        native = read(native_path)
        names.update(native['_invocations'])
        if native['config']['experiments']['architecture'] != 'x64':
            raise ValueError('Expected x64 Lambda source package')
        deployment = native['config']['deployment']
        if deployment['name'] != 'aws' or deployment['region'] != 'us-east-1':
            raise ValueError('Expected AWS us-east-1')
        sources.append({'directory': str(directory), 'trace_sha256': digest(directory / 'trace.json'),
                        'native_sha256': digest(native_path)})
    if identity is None or len(names) != 1:
        raise ValueError('Expected one shared Lambda function for the selected studies')
    return identity, settings, next(iter(names)), sources


def preflight(foundation_dir, cache, run_directories, state_dir, session=None):
    if session is None:
        import boto3
        session = boto3.Session()
    from botocore.config import Config
    options = Config(connect_timeout=10, read_timeout=30, retries={'total_max_attempts': 2})
    foundation_dir, state_dir, cache = Path(foundation_dir), Path(state_dir), Path(cache)
    original = read(foundation_dir / 'deployment-plan.json')
    data, settings, function, sources = comparison_input(run_directories)
    region = original['region']
    if region != 'us-east-1':
        raise ValueError('Expected the original us-east-1 diagnostic deployment')
    def client(name):
        return session.client(name, region_name=region, config=options)
    account = client('sts').get_caller_identity()['Account']
    if original['account'] != account:
        raise ValueError('AWS identity differs from owned foundation account')
    cf = client('cloudformation')
    stack = cf.describe_stacks(StackName=original['stack_name'])['Stacks'][0]
    tags = {item['Key']: item['Value'] for item in stack.get('Tags', [])}
    if tags.get('sebs.diagnostic.owner') != original['owner']:
        raise ValueError('Foundation stack ownership tag differs')
    if stack['StackStatus'] not in ('CREATE_COMPLETE', 'UPDATE_COMPLETE'):
        raise ValueError('Foundation stack is not ready')
    outputs = {item['OutputKey']: item['OutputValue'] for item in stack['Outputs']}
    resources = {item['LogicalResourceId']: item['PhysicalResourceId']
                 for page in cf.get_paginator('list_stack_resources').paginate(StackName=stack['StackId'])
                 for item in page['StackResourceSummaries']}
    for name in ['Server', 'Driver', 'EC2Role', 'ServerGroup', 'DriverGroup']:
        if name not in resources:
            raise ValueError('Missing owned foundation resource ' + name)
    if any(resources[name] != outputs[name + 'Id'] for name in ['Server', 'Driver']):
        raise ValueError('Foundation instance outputs differ from stack resources')
    ec2 = client('ec2')
    found = ec2.describe_instances(InstanceIds=[resources['Server'], resources['Driver']])
    instances = {i['InstanceId']: i for r in found['Reservations'] for i in r['Instances']}
    recorded = {}
    for name in ['Server', 'Driver']:
        instance = instances[resources[name]]
        if instance['State']['Name'] != 'running' or instance['Architecture'] != 'x86_64':
            raise ValueError(name + ' must be running and x86_64')
        profile = client('iam').get_instance_profile(
            InstanceProfileName=instance['IamInstanceProfile']['Arn'].split('/')[-1])['InstanceProfile']
        if [r['RoleName'] for r in profile['Roles']] != [resources['EC2Role']]:
            raise ValueError('Instance IAM profile does not use the owned EC2 role')
        recorded[name.lower()] = {key: instance.get(key) for key in [
            'InstanceId', 'InstanceType', 'PrivateIpAddress', 'SubnetId', 'VpcId', 'CpuOptions',
            'Placement', 'LaunchTime', 'Architecture', 'BlockDeviceMappings']}
    ssm_items = client('ssm').describe_instance_information(Filters=[
        {'Key': 'InstanceIds', 'Values': [resources['Server'], resources['Driver']]}])['InstanceInformationList']
    if any(next((i['PingStatus'] for i in ssm_items if i['InstanceId'] == resources[name]), None)
           != 'Online' for name in ['Server', 'Driver']):
        raise ValueError('Both owned VMs must be SSM Online')
    lam = client('lambda')
    live = lam.get_function_configuration(FunctionName=function)
    if (live['State'] != 'Active' or live['LastUpdateStatus'] != 'Successful' or
            live['Runtime'] != 'python3.12' or live['Architectures'] != ['x86_64'] or
            live['MemorySize'] != settings['memory']):
        raise ValueError('Current Lambda configuration differs from the recorded comparison')
    archive = cache / '710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
    archive_sha = digest(archive)
    if base64.b64encode(bytes.fromhex(archive_sha)).decode() != live['CodeSha256']:
        raise ValueError('Cached archive differs from deployed Lambda; do not rebuild or substitute it')
    s3 = client('s3')
    objects = []
    for table, keys in data['tables'].items():
        for key in keys:
            head = s3.head_object(Bucket=data['bucket']['bucket'], Key=key)
            objects.append({'table': table, 'key': key, 'bytes': head['ContentLength'],
                            'etag': head['ETag'], 'version_id': head.get('VersionId')})
    types = ec2.describe_instance_types(InstanceTypes=sorted(
        {i['InstanceType'] for i in recorded.values()}))['InstanceTypes']
    capacities = {t['InstanceType']: {'vcpus': t['VCpuInfo']['DefaultVCpus'],
                                   'memory_mib': t['MemoryInfo']['SizeInMiB']} for t in types}
    artifact = read(foundation_dir / 'deployment-artifact.json')
    report = {'checked_at': datetime.now(timezone.utc).isoformat(), 'account': account, 'region': region,
              'foundation_dir': str(foundation_dir), 'stack_id': stack['StackId'],
              'owner': original['owner'], 'artifact_bucket': original['bucket'],
              'resources': resources, 'instances': recorded, 'capacities': capacities,
              'function': function, 'lambda_code_sha256': live['CodeSha256'],
              'package_path': str(archive.resolve()), 'package_sha256': archive_sha,
              'input': data, 'input_objects': objects, 'settings': settings, 'sources': sources,
              'container_image': artifact['image'],
              'planned_service': {'threads': settings['threads'], 'duckdb_memory_mb': settings['duckdb-memory-mb'],
                  'container_memory_mib': settings['memory'], 'container_cpus': 2,
                  'note': 'EC2 CPU allocation is two vCPUs; this is not proof of equal Lambda CPU capacity.'},
              'scope': 'Read-only preflight; no SQL, role policies, uploads, installations or service changes'}
    state_dir.mkdir(parents=True, exist_ok=True)
    target = state_dir / 'preflight.json'
    target.write_text(json.dumps(report, indent=2, default=str) + '\n')
    print('Owned EC2 server and driver: running, SSM Online')
    print('Cached archive matches deployed Lambda:', function)
    print('SF10 objects verified:', len(objects), 'compressed bytes:', sum(o['bytes'] for o in objects))
    print('Execution settings:', json.dumps(report['planned_service']))
    print('EC2 capacities:', json.dumps(capacities))
    print('Scoped IAM access to the new benchmark bucket will be configured in the installation step.')
    print('Saved:', target)
    print(report['scope'])
    return report



def scoped_policy(plan):
    import posixpath
    keys = [item['key'] for item in plan['input_objects']]
    prefix = posixpath.commonpath([posixpath.dirname(key) for key in keys])
    if not prefix or not all(key.startswith(prefix + '/') for key in keys):
        raise ValueError('Cannot scope access to the recorded input prefix')
    bucket = plan['input']['bucket']['bucket']
    return {'Version': '2012-10-17', 'Statement': [
        {'Effect': 'Allow', 'Action': 's3:GetObject', 'Resource': f'arn:aws:s3:::{bucket}/{prefix}/*'},
        {'Effect': 'Allow', 'Action': ['lambda:GetFunctionConfiguration', 'lambda:InvokeFunction'],
         'Resource': f"arn:aws:lambda:{plan['region']}:{plan['account']}:function:{plan['function']}"}]}


def health_identity_matches(health, config):
    return (isinstance(health, dict) and health.get('status') == 'ready' and
            health.get('package_sha256') == config['package_sha256'] and
            health.get('input_identity') == config['input_identity'] and
            health.get('package_members_match') is True)


def install_program(request):
    return ('import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n' +
            inspect.getsource(health_identity_matches) + '\n' + REMOTE_INSTALL)


REMOTE_INSTALL = r'''
import hashlib,json,os,subprocess,time,urllib.request
from pathlib import Path
from zipfile import ZipFile
import boto3
root=Path('/opt/sebs-parallel');root.mkdir(exist_ok=True)
s3=boto3.client('s3',region_name=REQUEST['region'])
report={'role':REQUEST['role'],'status':'installing','benchmark_queries_submitted':0,
        'attempt_id':REQUEST.get('attempt_id','initial'),'phase':'artifacts'}
try:
    for name,item in REQUEST['files'].items():
        target=root/name
        s3.download_file(REQUEST['bucket'],item['key'],str(target))
        assert hashlib.sha256(target.read_bytes()).hexdigest()==item['sha256'],'Artifact differs: '+name
    config=json.loads((root/'config.json').read_text())
    report['phase']='extract-package'
    marker=root/'package.complete'
    if marker.exists():
        assert marker.read_text()==config['package_sha256'],'Previously extracted package differs'
    else:
        with ZipFile(root/'package.zip') as bundle:
            assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in bundle.namelist()),'Unsafe ZIP member'
            bundle.extractall(root/'package')
        marker.write_text(config['package_sha256'])
    # Account for propagation of the newly scoped IAM policy. Only HEAD is retried.
    report['phase']='input-access'
    first=config['input_objects'][0]
    for attempt in range(45):
        try:
            s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=first['key'])
            break
        except s3.exceptions.ClientError as error:
            if error.response['Error']['Code'] not in ('403','AccessDenied') or attempt==44:raise
            time.sleep(2)
    for item in config['input_objects']:
        head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Input object differs'
        if item.get('version_id'):assert head.get('VersionId')==item['version_id'],'Input version differs'
    report['phase']='native-runtime'
    image=config['container_image']
    if subprocess.run(['docker','image','inspect',image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
        subprocess.run(['docker','pull','--platform','linux/amd64',image],check=True)
    base=['docker','run','--rm','--platform','linux/amd64','--network','host',
          '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
          '-e','AWS_DEFAULT_REGION='+config['region'],
          '--mount','type=bind,src=/opt/sebs-parallel,dst=/opt/sebs-parallel,readonly',
          '-w','/opt/sebs-parallel/package']
    inspected=json.loads(subprocess.check_output(base+[image,'/opt/sebs-parallel/runtime.py','--inspect'],text=True))
    assert inspected['package_members_match'] and inspected['duckdb']=='2.0.0','Native package readiness failed'
    token=boto3.client('secretsmanager',region_name=config['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    endpoint='http://'+config['server_ip']+':8080'
    if REQUEST['role']=='server':
        subprocess.run(['systemctl','stop','sebs-overhead.service'],check=True)
        (root/'retired-service.json').write_text(json.dumps({'unit':'sebs-overhead.service','action':'stopped; original files retained'}))
        unit=''' + repr('''[Unit]
Description=Native SeBS SQL package on private EC2
After=docker.service network-online.target
Requires=docker.service
[Service]
Restart=on-failure
RestartSec=3
ExecStartPre=-/usr/bin/docker rm -f sebs-sql-parallel
ExecStart=__EXEC__
ExecStop=/usr/bin/docker stop sebs-sql-parallel
[Install]
WantedBy=multi-user.target
''') + r'''
        import shlex
        docker=['docker','run','--rm','--name','sebs-sql-parallel','--platform','linux/amd64',
                '--network','host','--memory',str(config['settings']['memory'])+'m',
                '--memory-swap',str(config['settings']['memory'])+'m','--cpus','2',
                '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
                '-e','AWS_DEFAULT_REGION='+config['region'],
                '--mount','type=bind,src=/opt/sebs-parallel,dst=/opt/sebs-parallel,readonly',
                '-w','/opt/sebs-parallel/package',image,'/opt/sebs-parallel/runtime.py']
        # Values are recorded AWS names/paths without systemd percent specifiers.
        unit=unit.replace('__EXEC__',shlex.join(docker))
        Path('/etc/systemd/system/sebs-parallel.service').write_text(unit)
        subprocess.run(['systemctl','daemon-reload'],check=True)
        subprocess.run(['systemctl','enable','--now','sebs-parallel.service'],check=True)
    # Wait for the private service; health requests do not execute SQL.
    report['phase']='private-health'
    health=None
    for attempt in range(90):
        try:
            request=urllib.request.Request(endpoint+'/health',headers={'Authorization':'Bearer '+token})
            with urllib.request.urlopen(request,timeout=3) as response:candidate=json.load(response)
            if not health_identity_matches(candidate,config):
                if attempt==89:raise RuntimeError('Expected native package identity not ready')
                time.sleep(2)
                continue
            health=candidate
            break
        except Exception:
            if attempt==89:raise
            time.sleep(2)
    assert health['package_sha256']==config['package_sha256'],'Private service package differs'
    assert health['input_identity']==config['input_identity'],'Private service input differs'
    assert health['threads']==config['settings']['threads'],'Private service threads differ'
    assert health['duckdb_memory_mb']==config['settings']['duckdb-memory-mb'],'Private service budget differs'
    assert int(health['memory_max'])==config['settings']['memory']*1024*1024,'Container memory differs'
    quota,period=map(int,health['cpu_max'].split())
    assert quota/period==2,'Container CPU cap differs'
    assert health['benchmark_queries_submitted']==0,'Service has already submitted SQL'
    live=boto3.client('lambda',region_name=config['region']).get_function_configuration(FunctionName=config['function'])
    assert live['CodeSha256']==config['lambda_code_sha256'],'Lambda changed after preflight'
    report.update(status='ready',package_sha256=config['package_sha256'],
        input_objects_verified=len(config['input_objects']),private_service=health,
        local_package=inspected,lambda_package_matches=True,
        note='No benchmark SQL or Lambda invocation submitted; readiness uses metadata and health only')
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error=str(error)[:1500])
finally:
    (root/'install-result.json').write_text(json.dumps(report,indent=2))
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],
                  Body=json.dumps(report,indent=2).encode(),ContentType='application/json')
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, default=str) + '\n')
    temporary.replace(path)


def live_context(directory, session=None):
    import boto3
    from botocore.config import Config
    directory = Path(directory)
    plan = read(directory / 'preflight.json')
    session = session or boto3.Session()
    options = Config(connect_timeout=10, read_timeout=30, retries={'total_max_attempts': 1})
    def client(name):
        return session.client(name, region_name=plan['region'], config=options)
    if client('sts').get_caller_identity()['Account'] != plan['account']:
        raise ValueError('AWS account differs from preflight')
    stack = client('cloudformation').describe_stacks(StackName=plan['stack_id'])['Stacks'][0]
    if ({t['Key']: t['Value'] for t in stack['Tags']}.get('sebs.diagnostic.owner') != plan['owner'] or
            stack['StackStatus'] not in ('CREATE_COMPLETE', 'UPDATE_COMPLETE')):
        raise ValueError('Owned foundation is not ready')
    return directory, plan, client


def install(directory, session=None):
    directory, plan, client = live_context(directory, session)
    receipt_path = directory / 'install.json'
    if receipt_path.exists():
        print('Installation already recorded. Use install-status; do not resubmit.')
        return read(receipt_path)
    package = Path(plan['package_path'])
    if digest(package) != plan['package_sha256']:
        raise ValueError('Cached ZIP changed; original preflight must not be substituted')
    if client('lambda').get_function_configuration(FunctionName=plan['function'])['CodeSha256'] != plan['lambda_code_sha256']:
        raise ValueError('Deployed Lambda changed after preflight')
    runtime = Path(__file__).with_name('parallel_ec2_runtime.py')
    runtime_sha = digest(runtime)
    identity = hashlib.sha256(json.dumps(plan['input'], sort_keys=True).encode()).hexdigest()
    installation = hashlib.sha256((plan['package_sha256']+runtime_sha+identity+datetime.now(timezone.utc).isoformat()).encode()).hexdigest()[:16]
    bucket, prefix = plan['artifact_bucket'], 'artifacts/sql-parallel/' + installation
    policy_name = 'ParallelSF10-' + plan['owner'][:16]
    policy = scoped_policy(plan)
    if 'ServiceSecret' not in plan['resources']:
        raise ValueError('Missing existing service authentication secret')
    with ZipFile(package) as bundle:
        members = {name: hashlib.sha256(bundle.read(name)).hexdigest() for name in bundle.namelist()
                   if not name.endswith('/') and (name.startswith('function/') or name == 'handler.py' or
                       name.endswith('.duckdb_extension') or name.endswith('.so'))}
    common = {key: plan[key] for key in ['region','input','input_objects','settings','package_sha256',
                                        'container_image','lambda_code_sha256','function']}
    common.update(input_identity=identity, package_members=members,
                  server_ip=plan['instances']['server']['PrivateIpAddress'],
                  secret_id=plan['resources']['ServiceSecret'])
    receipt = {'state': 'preparing', 'installation': installation, 'bucket': bucket, 'prefix': prefix,
               'policy_name': policy_name, 'policy_document': policy, 'role_name': plan['resources']['EC2Role'],
               'commands': {}, 'report_keys': {role: 'reports/sql-parallel-install/'+installation+'/'+role+'.json'
                                              for role in ['server','driver']},
               'scope': 'New host files/service and scoped policy on owned existing role; no SQL or new VMs'}
    # Record intent before mutation. Repeated install never silently resubmits.
    with receipt_path.open('x') as stream:
        json.dump(receipt, stream, indent=2)
    try:
        iam = client('iam')
        try:
            previous = iam.get_role_policy(RoleName=receipt['role_name'], PolicyName=policy_name)['PolicyDocument']
        except Exception as error:
            if getattr(error, 'response', {}).get('Error', {}).get('Code') != 'NoSuchEntity':
                raise
            previous = None
        if previous is not None and previous != policy:
            raise ValueError('Existing policy with this name differs; refusing to overwrite it')
        receipt['policy_existed'] = previous is not None
        save(receipt_path, receipt)
        iam.put_role_policy(RoleName=receipt['role_name'], PolicyName=policy_name,
                            PolicyDocument=json.dumps(policy))
        s3 = client('s3')
        s3.upload_file(str(package), bucket, prefix + '/package.zip')
        s3.put_object(Bucket=bucket, Key=prefix+'/runtime.py', Body=runtime.read_bytes())
        for role in ['server', 'driver']:
            config = {**common, 'role': role}
            body = json.dumps(config, indent=2).encode()
            config_key = prefix + '/config-' + role + '.json'
            s3.put_object(Bucket=bucket, Key=config_key, Body=body)
            request = {'region': plan['region'], 'bucket': bucket, 'role': role,
                'report_key': receipt['report_keys'][role], 'files': {
                    'package.zip': {'key': prefix+'/package.zip', 'sha256': plan['package_sha256']},
                    'runtime.py': {'key': prefix+'/runtime.py', 'sha256': runtime_sha},
                    'config.json': {'key': config_key, 'sha256': hashlib.sha256(body).hexdigest()}}}
            program = install_program(request)
            unit = 'sebs-parallel-install-' + role + '-' + installation[:8]
            command = shlex.join(['systemd-run', '--unit='+unit, '--collect',
                '--property=StandardOutput=append:/var/log/sebs-parallel-install-'+role+'.log',
                '--property=StandardError=append:/var/log/sebs-parallel-install-'+role+'.log',
                '/opt/sebs-overhead/control/bin/python', '-c', program])
            receipt['state'] = 'submitting-' + role
            save(receipt_path, receipt)
            response = client('ssm').send_command(InstanceIds=[plan['resources'][role.title()]],
                DocumentName='AWS-RunShellScript', Parameters={'commands':[command], 'executionTimeout':['120']})
            receipt['commands'][role] = response['Command']['CommandId']
            save(receipt_path, receipt)
        receipt['state'] = 'submitted'
    except BaseException as error:
        receipt.update(state='failed-or-unknown', error_type=type(error).__name__, error=str(error))
        raise
    finally:
        save(receipt_path, receipt)
    print('Installation submitted on existing server and driver; no SQL submitted.')
    print('Saved:', receipt_path)
    print('Use install-status; do not submit install again.')
    return receipt


def install_status(directory, session=None):
    directory, plan, client = live_context(directory, session)
    receipt = read(directory / 'install.json')
    reports = {}
    for role in ['server', 'driver']:
        command = receipt['commands'].get(role)
        if command:
            try:
                result = client('ssm').get_command_invocation(
                    CommandId=command, InstanceId=plan['resources'][role.title()])
                print(role, 'installation dispatch:', result['Status'])
                if result['Status'] in ('Failed','TimedOut','Cancelled'):
                    print(result.get('StandardOutputContent','')[-2000:])
                    print(result.get('StandardErrorContent','')[-2000:])
            except Exception as error:
                if getattr(error,'response',{}).get('Error',{}).get('Code') != 'InvocationDoesNotExist':raise
        try:
            response = client('s3').get_object(Bucket=receipt['bucket'], Key=receipt['report_keys'][role])
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
            print(role, 'installation readiness: pending; no result uploaded yet')
            continue
        report = json.loads(response['Body'].read())
        if report.get('attempt_id', 'initial') != receipt.get('active_attempt', 'initial'):
            print(role, 'installation readiness: pending; saved report belongs to previous attempt')
            continue
        expected_verification = receipt.get('verification_ids', {}).get(role)
        if expected_verification and report.get('verification_id') != expected_verification:
            print(role, 'readiness recheck: pending; saved report predates the recheck')
            continue
        save(directory / ('ready-'+role+'.json'), report)
        reports[role] = report
        print(role, 'readiness:', report['status'])
        if report['status'] == 'failed':
            print(report.get('error_type'), report.get('error'))
        else:
            print('  DuckDB:', report['private_service']['duckdb'],
                  'input objects:', report['input_objects_verified'],
                  'benchmark queries:', report['benchmark_queries_submitted'])
    ready = len(reports)==2 and all(r['status']=='ready' for r in reports.values())
    save(directory/'installation-status.json',{'all_ready':ready,'reports':reports})
    print('Both native package applications ready:', ready)
    return ready


def require_failed_access_reports(reports, attempt):
    if set(reports) != {'server','driver'}:
        raise ValueError('Need both terminal installation reports before resuming')
    for role, report in reports.items():
        if (report.get('status') != 'failed' or report.get('benchmark_queries_submitted') != 0 or
                report.get('attempt_id', 'initial') != attempt or
                report.get('error_type') != 'ClientError' or 'HeadObject' not in report.get('error','') or
                '403' not in report.get('error','')):
            raise ValueError('Resume is limited to this known-failed zero-query S3 access attempt: ' + role)


def resume_install(directory, session=None):
    directory, plan, client = live_context(directory, session)
    receipt_path = directory / 'install.json'
    receipt = read(receipt_path)
    s3 = client('s3')
    reports = {role: json.loads(s3.get_object(Bucket=receipt['bucket'],
        Key=receipt['report_keys'][role])['Body'].read()) for role in ['server','driver']}
    require_failed_access_reports(reports, receipt.get('active_attempt','initial'))
    if client('iam').get_role_policy(RoleName=receipt['role_name'],
            PolicyName=receipt['policy_name'])['PolicyDocument'] != receipt['policy_document']:
        raise ValueError('Live input policy changed; inspect before resuming')
    if client('lambda').get_function_configuration(FunctionName=plan['function'])['CodeSha256'] != plan['lambda_code_sha256']:
        raise ValueError('Native Lambda package changed after preflight')
    runtime = s3.get_object(Bucket=receipt['bucket'],Key=receipt['prefix']+'/runtime.py')['Body'].read()
    runtime_sha = hashlib.sha256(runtime).hexdigest()
    if runtime_sha != digest(Path(__file__).with_name('parallel_ec2_runtime.py')):
        raise ValueError('Staged runtime differs; this resume must not substitute code')
    configs = {}
    for role in ['server','driver']:
        key = receipt['prefix']+'/config-'+role+'.json'
        body = s3.get_object(Bucket=receipt['bucket'],Key=key)['Body'].read()
        config = json.loads(body)
        if (config['package_sha256'] != plan['package_sha256'] or config['input'] != plan['input'] or
                config['settings'] != plan['settings'] or config['role'] != role):
            raise ValueError('Staged installation configuration differs')
        configs[role] = (key, hashlib.sha256(body).hexdigest())
    attempt = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    history = directory/'install-history'/attempt
    save(history/'install.json',receipt)
    for role, report in reports.items():
        save(history/(role+'.json'),report)
    receipt.update(active_attempt=attempt,state='resuming',commands={})
    save(receipt_path,receipt)
    try:
        for role in ['server','driver']:
            config_key, config_sha = configs[role]
            request={'region':plan['region'],'bucket':receipt['bucket'],'role':role,
                'attempt_id':attempt,'report_key':receipt['report_keys'][role],'files':{
                    'package.zip':{'key':receipt['prefix']+'/package.zip','sha256':plan['package_sha256']},
                    'runtime.py':{'key':receipt['prefix']+'/runtime.py','sha256':runtime_sha},
                    'config.json':{'key':config_key,'sha256':config_sha}}}
            program=install_program(request)
            command=shlex.join(['systemd-run','--unit=sebs-parallel-retry-'+role+'-'+attempt.lower(),
                '--collect','--property=StandardOutput=append:/var/log/sebs-parallel-install-'+role+'.log',
                '--property=StandardError=append:/var/log/sebs-parallel-install-'+role+'.log',
                '/opt/sebs-overhead/control/bin/python','-c',program])
            receipt['state']='resubmitting-'+role
            save(receipt_path,receipt)
            result=client('ssm').send_command(InstanceIds=[plan['resources'][role.title()]],
                DocumentName='AWS-RunShellScript',Parameters={'commands':[command],'executionTimeout':['120']})
            receipt['commands'][role]=result['Command']['CommandId']
            save(receipt_path,receipt)
        receipt['state']='submitted'
    except BaseException as error:
        receipt.update(state='failed-or-unknown',error_type=type(error).__name__,error=str(error))
        raise
    finally:
        save(receipt_path,receipt)
    print('Known-failed installation resumed with the same staged artifacts; no SQL submitted.')
    print('Previous attempt preserved:',history)
    print('Use install-status; do not submit resume again while pending.')
    return receipt


def access_program(targets, region):
    return 'import json\nTARGETS=json.loads('+repr(json.dumps(targets))+')\nREGION='+repr(region)+'\n'+r"""
import boto3
from botocore.config import Config
session=boto3.Session(region_name=REGION)
options=Config(connect_timeout=5,read_timeout=10,retries={'total_max_attempts':1})
try:
    credentials=session.get_credentials()
    print('Credential source:',credentials.method if credentials else 'none',flush=True)
    identity=session.client('sts',config=options).get_caller_identity()
    print('Identity:',identity['Arn'],flush=True)
except Exception as error:
    print('Identity check:',type(error).__name__,str(error),flush=True)
s3=session.client('s3',config=options)
for label,bucket,key in TARGETS:
    try:
        result=s3.head_object(Bucket=bucket,Key=key)
        print(json.dumps({'target':label,'bucket':bucket,'key':key,'status':'allowed',
                          'bytes':result['ContentLength']}),flush=True)
    except Exception as error:
        response=getattr(error,'response',{})
        print(json.dumps({'target':label,'bucket':bucket,'key':key,'status':'failed',
              'error_type':type(error).__name__,'error':response.get('Error'),
              'request_id':response.get('ResponseMetadata',{}).get('RequestId')}),flush=True)
print('No SQL or configuration changes.',flush=True)
"""


def access_check(directory, session=None):
    import time
    directory, plan, client = live_context(directory, session)
    receipt = read(directory / 'install.json')
    live_policy = client('iam').get_role_policy(RoleName=receipt['role_name'],
        PolicyName=receipt['policy_name'])['PolicyDocument']
    print('Live scoped IAM policy matches saved policy:', live_policy == receipt['policy_document'])
    role = client('iam').get_role(RoleName=receipt['role_name'])['Role']
    print('Role permissions boundary:', role.get('PermissionsBoundary', 'none'))
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    first = plan['input_objects'][0]
    ssm = client('ssm')
    for role_name in ['server', 'driver']:
        targets = [(name, receipt['bucket'], receipt['prefix']+'/'+key) for name, key in [
            ('package artifact','package.zip'),('runtime artifact','runtime.py'),
            ('configuration artifact','config-'+role_name+'.json')]]
        targets.append(('SF10 input',plan['input']['bucket']['bucket'],first['key']))
        command = shlex.join(['/opt/sebs-overhead/control/bin/python','-c',
                              access_program(targets,plan['region'])])
        instance = plan['resources'][role_name.title()]
        command_id = ssm.send_command(InstanceIds=[instance], DocumentName='AWS-RunShellScript',
            Parameters={'commands':[command],'executionTimeout':['120']})['Command']['CommandId']
        target = directory/'access-checks'/(stamp+'-'+role_name+'.json')
        save(target,{'command_id':command_id,'instance_id':instance,'targets':targets})
        print(role_name,'read-only probe command:',command_id,flush=True)
        for attempt in range(25):
            try:
                result=ssm.get_command_invocation(CommandId=command_id,InstanceId=instance)
            except Exception as error:
                if getattr(error,'response',{}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
                time.sleep(2)
                continue
            if result['Status'] not in ('Pending','InProgress','Delayed'):
                save(target,{'command_id':command_id,'instance_id':instance,'result':result})
                print('Probe status:',result['Status'])
                print(result.get('StandardOutputContent',''))
                print(result.get('StandardErrorContent',''))
                break
            time.sleep(2)
        else:
            print('Probe still pending; inspect the recorded command ID, do not resubmit blindly.')

REMOTE_VERIFY_DRIVER = r'''
import hashlib,json,subprocess,time,urllib.request
from pathlib import Path
import boto3
root=Path('/opt/sebs-parallel')
s3=boto3.client('s3',region_name=REQUEST['region'])
report={'role':'driver','status':'checking','benchmark_queries_submitted':0,
        'attempt_id':REQUEST['attempt_id'],'verification_id':REQUEST['verification_id'],
        'phase':'existing-artifacts'}
try:
    body=(root/'config.json').read_bytes()
    assert hashlib.sha256(body).hexdigest()==REQUEST['config_sha256'],'Existing driver config differs'
    assert hashlib.sha256((root/'runtime.py').read_bytes()).hexdigest()==REQUEST['runtime_sha256'],'Runtime differs'
    config=json.loads(body)
    assert config['role']=='driver','Expected existing driver config'
    base=['docker','run','--rm','--platform','linux/amd64','--network','host',
          '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
          '-e','AWS_DEFAULT_REGION='+config['region'],
          '--mount','type=bind,src=/opt/sebs-parallel,dst=/opt/sebs-parallel,readonly',
          '-w','/opt/sebs-parallel/package',config['container_image'],
          '/opt/sebs-parallel/runtime.py','--inspect']
    inspected=json.loads(subprocess.check_output(base,text=True))
    for item in config['input_objects']:
        head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Input object differs'
    token=boto3.client('secretsmanager',region_name=config['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    report['phase']='private-health'
    for attempt in range(60):
        try:
            request=urllib.request.Request('http://'+config['server_ip']+':8080/health',
                                           headers={'Authorization':'Bearer '+token})
            with urllib.request.urlopen(request,timeout=3) as response:health=json.load(response)
            if not health_identity_matches(health,config):
                raise RuntimeError('Expected native service identity not ready')
            break
        except Exception:
            if attempt==59:raise
            time.sleep(2)
    assert health['threads']==config['settings']['threads'],'Thread count differs'
    assert health['duckdb_memory_mb']==config['settings']['duckdb-memory-mb'],'DuckDB budget differs'
    assert int(health['memory_max'])==config['settings']['memory']*1024*1024,'Container memory differs'
    quota,period=map(int,health['cpu_max'].split())
    assert quota/period==2,'Container CPU cap differs'
    assert health['benchmark_queries_submitted']==0,'Native service has already submitted SQL'
    live=boto3.client('lambda',region_name=config['region']).get_function_configuration(FunctionName=config['function'])
    assert live['CodeSha256']==config['lambda_code_sha256'],'Lambda package changed'
    report.update(status='ready',package_sha256=config['package_sha256'],
        input_objects_verified=len(config['input_objects']),private_service=health,
        local_package=inspected,lambda_package_matches=True,
        note='Driver-only recheck; no service restart, package replacement, SQL or Lambda invocation')
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error=str(error)[:1500])
finally:
    (root/'driver-verification.json').write_text(json.dumps(report,indent=2))
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],
                  Body=json.dumps(report,indent=2).encode(),ContentType='application/json')
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''


def verify_driver(directory, session=None):
    directory, plan, client = live_context(directory, session)
    receipt_path = directory/'install.json'
    receipt = read(receipt_path)
    s3 = client('s3')
    reports={role:json.loads(s3.get_object(Bucket=receipt['bucket'],Key=receipt['report_keys'][role])['Body'].read())
             for role in ['server','driver']}
    server, driver = reports['server'], reports['driver']
    attempt = receipt.get('active_attempt','initial')
    if any(r.get('attempt_id','initial') != attempt for r in reports.values()):
        raise ValueError('Reports do not match the active installation attempt')
    if server.get('status') != 'ready' or server.get('benchmark_queries_submitted') != 0:
        raise ValueError('Expected ready, zero-query server; refusing to restart it')
    if driver.get('status') == 'ready':
        print('Driver already ready; no recheck submitted.')
        return
    if (driver.get('status') != 'failed' or driver.get('error_type') != 'KeyError' or
            driver.get('error') != "'package_sha256'" or driver.get('benchmark_queries_submitted') != 0):
        raise ValueError('This repair is limited to the known health identity race')
    if receipt.get('verification_ids',{}).get('driver'):
        raise ValueError('Driver verification already submitted; use install-status')
    config_body=s3.get_object(Bucket=receipt['bucket'],Key=receipt['prefix']+'/config-driver.json')['Body'].read()
    config=json.loads(config_body)
    if (config['package_sha256'] != plan['package_sha256'] or config['input'] != plan['input'] or
            config['settings'] != plan['settings']):
        raise ValueError('Frozen driver configuration differs')
    runtime=s3.get_object(Bucket=receipt['bucket'],Key=receipt['prefix']+'/runtime.py')['Body'].read()
    runtime_sha=hashlib.sha256(runtime).hexdigest()
    if runtime_sha != digest(Path(__file__).with_name('parallel_ec2_runtime.py')):
        raise ValueError('Frozen runtime differs')
    verification=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    history=directory/'install-history'/('driver-verify-'+verification)
    save(history/'install.json',receipt)
    save(history/'driver.json',driver)
    request={'region':plan['region'],'bucket':receipt['bucket'],'report_key':receipt['report_keys']['driver'],
             'attempt_id':attempt,'verification_id':verification,
             'config_sha256':hashlib.sha256(config_body).hexdigest(),'runtime_sha256':runtime_sha}
    program=('import json\nREQUEST=json.loads('+repr(json.dumps(request))+')\n'+
             inspect.getsource(health_identity_matches)+'\n'+REMOTE_VERIFY_DRIVER)
    receipt.setdefault('verification_ids',{})['driver']=verification
    save(receipt_path,receipt)
    command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
    result=client('ssm').send_command(InstanceIds=[plan['resources']['Driver']],
        DocumentName='AWS-RunShellScript',Parameters={'commands':[command],'executionTimeout':['300']})
    receipt['driver_verification_command']=result['Command']['CommandId']
    save(receipt_path,receipt)
    print('Driver-only readiness recheck submitted:',receipt['driver_verification_command'])
    print('No service restart, package replacement, SQL or Lambda invocation. Use install-status.')

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['preflight','install','install-status','access-check','resume-install','verify-driver'])
    parser.add_argument('--foundation-dir', type=Path, default=Path('results/sql-aws-overhead'))
    parser.add_argument('--cache', type=Path, default=Path('cache-sql-parallel-aws'))
    parser.add_argument('--runs', type=Path, action='append')
    parser.add_argument('--state-dir', type=Path, default=Path('results/sql-parallel-aws-ec2'))
    args = parser.parse_args()
    if args.command == 'preflight':
        if not args.runs:parser.error('preflight requires --runs')
        preflight(args.foundation_dir, args.cache, args.runs, args.state_dir)
    elif args.command == 'install':
        install(args.state_dir)
    elif args.command == 'verify-driver':
        verify_driver(args.state_dir)
    elif args.command == 'resume-install':
        resume_install(args.state_dir)
    elif args.command == 'access-check':
        access_check(args.state_dir)
    else:
        install_status(args.state_dir)


if __name__ == '__main__':
    main()

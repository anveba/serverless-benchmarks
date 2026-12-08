"""Attach the native SQL experiment to an immutable existing AWS deployment.

No function updates, data generation, storage allocation or credential export.
"""
import base64
import copy
import hashlib
import importlib.util
import json
from pathlib import Path

from sebs.aws.function import LambdaFunction
from sebs.aws.triggers import LibraryTrigger
from sebs.experiments.config import Config
from sebs.utils import LoggingHandlers, get_resource_path


class SnapshotConfig:
    def __init__(self, snapshot):
        self.snapshot = copy.deepcopy(snapshot)
        self.region = snapshot['region']

    def serialize(self):
        return copy.deepcopy(self.snapshot)


class AWSInvocationClient:
    """Only the SDK invocation context required by the native LibraryTrigger."""
    def __init__(self, session, snapshot):
        self.session = session
        self.config = SnapshotConfig(snapshot)

    def get_lambda_client(self):
        from botocore.config import Config as SDKConfig
        return self.session.client('lambda', region_name=self.config.region,
            config=SDKConfig(retries={'total_max_attempts':1}))


class FrozenSqlBenchmark:
    def __init__(self, expected):
        path = get_resource_path('benchmarks','700.analytics','710.sql-query','input.py')
        spec = importlib.util.spec_from_file_location('sebs_attached_sql_input',path)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.expected = copy.deepcopy(expected)

    def validate_output(self, payload, output, storage):
        return self.module.validate_output(None,payload,output,'python',storage,
                                           reference_rows=self.expected)


def bind(experiment, attachment, output_dir, session=None, check_only=False):
    from sebs.experiments.sql_parallel import validate_settings
    data = json.loads(Path(attachment).read_text()) if not isinstance(attachment,dict) else copy.deepcopy(attachment)
    if data.get('provider') == 'azure':
        from sebs.experiments.sql_azure_attachment import bind as bind_azure
        return bind_azure(experiment,data,output_dir,session,check_only)
    if data.get('provider') == 'gcp':
        from sebs.experiments.sql_gcp_attachment import bind as bind_gcp
        return bind_gcp(experiment,data,output_dir,session,check_only)
    settings = validate_settings(experiment.config.experiment_settings('sql-parallel'))
    experiment._out=Path(output_dir)/'sql-parallel'
    if not check_only and experiment._out.exists() and any(experiment._out.iterdir()):
        raise ValueError('Use a fresh output directory; sql-parallel state already exists')
    if experiment.config.update_code or experiment.config.update_storage:
        raise ValueError('Attachment mode forbids code/storage updates')
    if data.get('schema_version') != 1 or data['region'] != 'us-east-1':
        raise ValueError('Unsupported attachment schema or region')
    if (data['deployment']['name']!='aws' or data['deployment']['region']!=data['region'] or
            data['deployment']['credentials']!={'account_id':data['account']}):
        raise ValueError('Attached deployment metadata differs or contains credentials')
    function = LambdaFunction.deserialize(data['function'])
    if (function.benchmark != '710.sql-query' or function.config.memory != settings['memory'] or
            experiment.config.serialize()['architecture'] != 'x64' or
            not function.arn.startswith('arn:aws:lambda:'+data['region']+':'+data['account']+':function:')):
        raise ValueError('Function identity/allocation differs from experiment')
    if len(base64.b64decode(data['code_sha256'])) != 32:
        raise ValueError('Invalid frozen Lambda code hash')
    identity = hashlib.sha256(json.dumps(data['input'],sort_keys=True).encode()).hexdigest()
    if identity != data['input_identity']:
        raise ValueError('Frozen input manifest identity differs')
    if max(settings['workers']) > data['concurrency_budget']:
        raise ValueError('Requested workers exceed the recorded regional concurrency budget')
    if any(q not in data['expected'] for q in settings['queries']):
        raise ValueError('Missing frozen validated answers')
    if settings['access-mode'] != data['input']['access_mode']:
        raise ValueError('Access mode differs from frozen input')
    if session is None:
        import boto3
        session = boto3.Session(region_name=data['region'])
    from botocore.config import Config as SDKConfig
    options=SDKConfig(connect_timeout=10,read_timeout=30,retries={'total_max_attempts':1})
    if session.client('sts',config=options).get_caller_identity()['Account'] != data['account']:
        raise ValueError('AWS identity differs from frozen deployment account')
    lam=session.client('lambda',region_name=data['region'],config=options)
    live=lam.get_function_configuration(FunctionName=function.name)
    if (live['CodeSha256'] != data['code_sha256'] or live['MemorySize'] != settings['memory'] or
            live['State'] != 'Active' or live['LastUpdateStatus'] != 'Successful' or
            live['Architectures'] != ['x86_64'] or live['Runtime'] != 'python3.12'):
        raise ValueError('Live Lambda package/runtime/allocation changed')
    s3=session.client('s3',region_name=data['region'],config=options)
    for item in data['input_objects']:
        head=s3.head_object(Bucket=data['input']['bucket']['bucket'],Key=item['key'])
        if head['ContentLength'] != item['bytes'] or head['ETag'] != item['etag']:
            raise ValueError('Input object differs from frozen study')
    deployment=AWSInvocationClient(session,data['deployment'])
    trigger=LibraryTrigger(function.name,deployment)
    handlers=LoggingHandlers(filename=str(Path(output_dir)/'out.log'))
    trigger.logging_handlers=handlers
    experiment.logging_handlers=handlers
    experiment._settings=settings
    experiment._input=copy.deepcopy(data['input'])
    experiment._input['queries']=settings['queries']
    experiment._function=function
    experiment._trigger=trigger
    experiment._deployment=deployment
    experiment._benchmark=FrozenSqlBenchmark(data['expected'])
    experiment._storage=None
    experiment._out=Path(output_dir)/'sql-parallel'
    if not check_only:
        experiment._out.mkdir(parents=True,exist_ok=True)
        if any(experiment._out.iterdir()):
            raise ValueError('Use a fresh output directory; sql-parallel state already exists')
    return {'status':'ATTACHMENT_READY','function':function.name,
            'package_sha256':data['code_sha256'],'input_objects':len(data['input_objects']),
            'workers':settings['workers'],'benchmark_queries_submitted':0,
            'native_experiment':type(experiment).__name__,'native_trigger':type(trigger).__name__}


def run_attached(config_path, attachment_path, output_dir, check_only=False):
    from sebs.experiments.sql_parallel import SqlParallel
    config=json.loads(Path(config_path).read_text())
    if config['deployment']['name'] not in ('aws','azure','gcp'):raise ValueError('Attachment mode supports AWS, Azure and GCP only')
    output=Path(output_dir);output.mkdir(parents=True,exist_ok=True)
    experiment=SqlParallel(Config.deserialize(config['experiments']))
    report=experiment.prepare_existing(attachment_path,output,check_only=check_only)
    print(json.dumps(report),flush=True)
    if not check_only:
        experiment.run()

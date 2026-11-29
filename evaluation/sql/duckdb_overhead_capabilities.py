"""Probe perf-counter availability on existing EC2/Lambda applications; no SQL or configuration changes."""
import argparse
import base64
from datetime import datetime, timezone
import json
from pathlib import Path

from .duckdb_overhead_aws import context, stack_info
from .duckdb_overhead_replay import read, save, ssm_command


PROBE = r'''
import base64,json,urllib.request,urllib.error
from pathlib import Path
import boto3
from botocore.config import Config
expected=__EXPECTED__
cfg=json.loads(Path('/opt/sebs-overhead/config.json').read_text())
lam=boto3.client('lambda',region_name=cfg['region'],config=Config(retries={'total_max_attempts':1},read_timeout=180,connect_timeout=10))
s3=boto3.client('s3',region_name=cfg['region'])
configuration=lam.get_function_configuration(FunctionName=cfg['function_name'])
assert configuration['CodeSha256']==expected['function_sha256'],'Lambda package drift'
assert configuration['State']=='Active' and configuration['LastUpdateStatus']=='Successful','Lambda not ready'
token=boto3.client('secretsmanager',region_name=cfg['region']).get_secret_value(SecretId=cfg['secret_id'])['SecretString']
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
opener=urllib.request.build_opener(NoRedirect())
for backend in ('ec2','lambda'):
    payload=json.dumps({'query':'capabilities'}).encode()
    if backend=='lambda':
        response=lam.invoke(FunctionName=cfg['function_name'],InvocationType='RequestResponse',Payload=payload)
        data=json.load(response['Payload'])
        assert not response.get('FunctionError'),'Lambda capability probe failed'
    else:
        request=urllib.request.Request(cfg['server_endpoint']+'/query',data=payload,
            headers={'Content-Type':'application/json','Authorization':'Bearer '+token})
        with opener.open(request,timeout=60) as response:data=json.load(response)
    assert data.get('query')=='capabilities' and data.get('result',{}).get('ok'),'Unsupported capability probe'
    assert data['runtime']['adapter_sha256']==expected['adapter_sha256'],'Adapter drift'
    assert data['runtime']['source_sha256']==expected['sources'],'Core source drift'
    assert data['runtime']['manifest_sha256']==expected['manifest_sha256'],'Input drift'
    s3.put_object(Bucket=cfg['bucket'],Key=expected['prefix']+backend+'.json',Body=json.dumps(data,indent=2).encode(),ContentType='application/json')
    print(backend,json.dumps(data['capabilities']),flush=True)
print('Both capability reports saved. No SQL or configuration changes; no request retried.',flush=True)
'''


def collect(folder):
    plan,cf,s3=context(folder);stack=stack_info(cf,plan)
    if stack is None or stack['StackStatus']!='UPDATE_COMPLETE':raise ValueError('Wait for UPDATE_COMPLETE')
    if not read(folder/'readiness/latest.json').get('all_ready'):raise ValueError('Run readiness after the adapter refresh first')
    built=read(folder/'build/build-status.json');artifact=read(folder/'deployment-artifact.json')
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory=folder/'counter-capabilities'/stamp
    expected={'function_sha256':base64.b64encode(bytes.fromhex(artifact['sha256'])).decode(),
        'adapter_sha256':artifact['adapter_sha256'],'sources':artifact.get('sources',built['sources']),
        'manifest_sha256':built['manifest_sha256'],'prefix':'reports/counter-capabilities/'+stamp+'/'}
    save(directory/'request.json',expected)
    outputs={x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
    program=PROBE.replace('__EXPECTED__',repr(expected))
    # ssm_command wraps Python in its own shell heredoc.
    ssm_command(folder,plan,outputs['DriverId'],program,'counter-capabilities-'+stamp)
    reports={}
    for backend in ('ec2','lambda'):
        report=json.load(s3.get_object(Bucket=plan['bucket'],Key=expected['prefix']+backend+'.json')['Body'])
        save(directory/(backend+'.json'),report);reports[backend]=report['capabilities']
    save(directory/'summary.json',reports)
    print('Saved:',directory)
    print('No SQL, privilege changes, installations, resource resizing or deployments. Probe counts are availability checks, not benchmark results.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    args=parser.parse_args();collect(args.state_dir)


if __name__=='__main__':main()

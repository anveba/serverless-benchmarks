"""Private serial native DuckDB service with frozen memory/thread profiles."""
import argparse
import copy
import hashlib
from http.server import HTTPServer
import json
import os
from pathlib import Path
import sys
import time

if __package__:
    from .parallel_ec2_runtime import Handler,inspect_package
else:
    from parallel_ec2_runtime import Handler,inspect_package


def select_profile(config,name):
    matches=[p for p in config['profiles'] if p['name']==name]
    if len(matches)!=1:raise ValueError('Unknown frozen profile')
    return copy.deepcopy(matches[0])


class Application:
    def __init__(self,config,profile,native,credentials):
        self.config,self.profile,self.native,self.credentials=config,profile,native,credentials
        self.queries=0

    def execute(self,payload):
        if not isinstance(payload,dict) or set(payload)!={'query','profile'} or payload['query'] not in ('q6','q1','q12'):
            raise ValueError('Expected one fixed query and profile')
        profile=select_profile(self.config,payload['profile'])
        if any(profile[key]!=self.profile[key] for key in ('container_cpus','container_memory_mib','duckdb_memory_mb')):
            raise ValueError('Memory profile differs from the running container')
        credentials=self.credentials.get_frozen_credentials()
        if not credentials.token:raise RuntimeError('Expected temporary role credentials')
        os.environ.update(AWS_ACCESS_KEY_ID=credentials.access_key,AWS_SECRET_ACCESS_KEY=credentials.secret_key,
                          AWS_SESSION_TOKEN=credentials.token,AWS_REGION=self.config['region'])
        event=copy.deepcopy(self.config['input'])
        event.update(queries=[payload['query']],threads=profile['threads'],
                     memory_limit_mb=profile['duckdb_memory_mb'],profile=False,s3_accounting=False)
        self.native.validate_event(event)
        self.queries+=1
        begin=time.perf_counter();result=self.native.handler(event);elapsed=time.perf_counter()-begin
        return {'result':result,'app_handler_s':elapsed,'first_request':self.queries==1,
                'query':payload['query'],'profile':profile}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,required=True)
    parser.add_argument('--profile',required=True)
    parser.add_argument('--inspect',action='store_true')
    args=parser.parse_args();config=json.loads((args.root/'config.json').read_text())
    profile=select_profile(config,args.profile)
    package=args.root/'package';sys.path[:0]=[str(package),str(package/'.python_packages/lib/site-packages')]
    check={**config,'settings':{'threads':profile['threads'],'duckdb-memory-mb':profile['duckdb_memory_mb']}}
    identity=inspect_package(check,args.root)
    if identity['cpu_max']!=str(profile['container_cpus']*100000)+' 100000' or identity['memory_max']!=str(profile['container_memory_mib']*1024*1024):
        raise ValueError('Container CPU/memory allocation differs')
    identity.update(profile=profile,
        available_profiles=[p['name'] for p in config['profiles'] if p['container_memory_mib']==profile['container_memory_mib']],
        config_sha256=hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        runtime_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        base_runtime_sha256=hashlib.sha256(Path(__file__).with_name('parallel_ec2_runtime.py').read_bytes()).hexdigest())
    if args.inspect:print(json.dumps(identity));return
    import boto3
    session=boto3.Session(region_name=config['region']);credentials=session.get_credentials()
    if credentials is None:raise RuntimeError('Instance-role credentials unavailable')
    token=session.client('secretsmanager').get_secret_value(SecretId=config['secret_id'])['SecretString']
    from function import function as native
    server=HTTPServer((config['server_ip'],8081),Handler)
    server.application=Application(config,profile,native,credentials);server.token=token;server.identity=identity
    print(json.dumps({'status':'listening','profile':profile['name'],'port':8081}),flush=True)
    server.serve_forever()


if __name__=='__main__':main()

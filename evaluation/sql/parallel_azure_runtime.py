"""Serial private Azure VM stage adapter around the unmodified native package."""
import argparse
import copy
import hashlib
from http.server import HTTPServer
import json
import os
from pathlib import Path
import platform
import sys
import time

if __package__:
    from .parallel_ec2_runtime import Handler as BaseHandler
    from .parallel_ec2_cluster_runtime import validate_task
else:
    from parallel_ec2_runtime import Handler as BaseHandler
    from parallel_ec2_cluster_runtime import validate_task


def signature(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def inspect(config,root,profile):
    package=root/'package'
    for name,sha in config['package_members'].items():
        if hashlib.sha256((package/name).read_bytes()).hexdigest()!=sha:raise ValueError('Frozen package changed: '+name)
    import duckdb
    if duckdb.__version__!='2.0.0':raise ValueError('DuckDB version changed')
    def read(path):
        try:return Path(path).read_text().strip()
        except OSError:return None
    cpu=read('/sys/fs/cgroup/cpu.max');memory=read('/sys/fs/cgroup/memory.max')
    if cpu!=str(profile['container_cpus']*100000)+' 100000' or memory!=str(profile['container_memory_mib']*2**20):
        raise ValueError('Container CPU/memory limits differ')
    return {'package_sha256':config['package_sha256'],'input_identity':config['input_identity'],
            'worker':config['worker_index'],'duckdb':'2.0.0','python':platform.python_version(),
            'cpu_max':cpu,'memory_max':memory,'platform':platform.machine(),
            'active_container_cpus':profile['container_cpus'],'active_container_memory_mib':profile['container_memory_mib'],
            'config_sha256':signature(config),'runtime_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            'cpuinfo':read('/proc/cpuinfo'),'query_memory_mb':profile['duckdb_memory_mb']}


class Application:
    def __init__(self,config,profile,native,storage):
        self.config,self.profile,self.native,self.storage=config,profile,native,storage;self.queries=0
    def execute(self,payload):
        task=copy.deepcopy(payload)
        diagnostic=task.pop('blob_accounting',False)
        if type(diagnostic) is not bool:raise ValueError('Invalid diagnostic flag')
        profile_name=task.pop('profile',self.profile['name'])
        profiles=[p for p in self.config['profiles'] if p['name']==profile_name]
        if len(profiles)!=1:raise ValueError('Unknown frozen profile')
        profile=profiles[0]
        if any(profile[k]!=self.profile[k] for k in ('container_cpus','container_memory_mib')):
            raise ValueError('Running container allocation differs from requested profile')
        task=validate_task(task,self.config)
        event=copy.deepcopy(self.config['input']);event.update(task)
        event.update(threads=profile['threads'],memory_limit_mb=profile['duckdb_memory_mb'],profile=diagnostic,s3_accounting=False)
        self.native.validate_event(event);self.queries+=1
        begin=time.perf_counter()
        if diagnostic:
            from handler.blob_accounting import Accounting
            with Accounting(self.storage) as counter:output=self.native.handler(event)
            output['blob_accounting']=counter.report()
        else:output=self.native.handler(event)
        return {'result':output,'app_handler_s':time.perf_counter()-begin,'first_request':self.queries==1,
                'worker':self.config['worker_index'],'profile':profile}


class Handler(BaseHandler):
    def do_POST(self):
        if not self.authorized():return self.respond(401,{'error':'Unauthorized'})
        if self.path!='/query':return self.respond(404,{'error':'Not found'})
        try:
            length=int(self.headers.get('Content-Length','0'))
            if not 0<length<=131072:raise ValueError('Request too large')
            payload=json.loads(self.rfile.read(length))
            result=self.server.application.execute(payload)
        except ValueError as error:return self.respond(400,{'error_type':type(error).__name__,'error':'Unsupported frozen request'})
        except Exception as error:return self.respond(500,{'error_type':type(error).__name__,'error':'Native request failed; no retry'})
        return self.respond(200,result)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--root',type=Path,required=True)
    parser.add_argument('--profile',required=True);parser.add_argument('--inspect',action='store_true');args=parser.parse_args()
    config=json.loads((args.root/'config.json').read_text())
    profiles=[p for p in config['profiles'] if p['name']==args.profile]
    if len(profiles)!=1:raise ValueError('Unknown active profile')
    profile=profiles[0];package=args.root/'package'
    sys.path[:0]=[str(package),str(package/'.python_packages/lib/site-packages')]
    identity=inspect(config,args.root,profile)
    if args.inspect:print(json.dumps(identity));return
    from handler.storage import storage
    client=storage.get_instance(os.environ['STORAGE_CONNECTION_STRING'])
    from handler import function
    server=HTTPServer((config['server_ip'],8081),Handler)
    server.application=Application(config,profile,function,client)
    server.token=os.environ['SEBS_SERVICE_TOKEN'];server.identity=identity
    print(json.dumps({'status':'listening','worker':config['worker_index'],'profile':args.profile}),flush=True)
    server.serve_forever()


if __name__=='__main__':main()

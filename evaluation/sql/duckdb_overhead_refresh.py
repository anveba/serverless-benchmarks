"""Install a recorded diagnostic Python revision; SQL/data/native wheels stay fixed."""
import argparse
import base64
import hashlib
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from zipfile import ZipFile

from .duckdb_overhead import digest
from .duckdb_overhead_aws import context, stack_info
from .duckdb_overhead_replay import save, read


def revised_zip(before, after, adapter, sources, replacements=None):
    replacements = {**(replacements or {}), 'duckdb_overhead_runtime.py': adapter}
    if set(replacements) - {'duckdb_overhead_runtime.py','duckdb_overhead_runner.py','duckdb_overhead_entry.py','duckdb_overhead_native_runtime.py','calibration.so','native-calibration.json'}:
        raise ValueError('Only diagnostic implementation and recorded calibration files can be replaced')
    with ZipFile(before) as source, ZipFile(after, 'w') as target:
        for name, sha in sources.items():
            if hashlib.sha256(source.read(name)).hexdigest() != sha: raise ValueError('Core source differs')
        for member in source.infolist():
            data = replacements[member.filename].read_bytes() if member.filename in replacements else source.read(member)
            target.writestr(member, data)
        for name,path in replacements.items():
            if name not in source.namelist():target.writestr(name,path.read_bytes())


APPLY = r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
import boto3
request=__REQUEST__
root=Path('/opt/sebs-overhead');cfg=json.loads((root/'config.json').read_text())
jobs=root/'jobs';jobs.mkdir(exist_ok=True)
with (jobs/'.submit-lock').open('a') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    active=jobs/'active.json'
    if active.exists():
        previous=json.loads(active.read_text());state=jobs/previous['run_id']/'status.json'
        if not state.exists() or json.loads(state.read_text()).get('state')!='complete':
            raise RuntimeError('Driver job unresolved; no adapter changes')
    package=root/'package'
    def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()
    old_sources=request.get('before_sources',request['sources'])
    for name,sha in request['sources'].items():
        assert digest(package/name) in (old_sources[name],sha),'Core source differs'
    assert digest(package/'manifest.json')==request['manifest_sha256'],'Manifest differs'
    path=package/'duckdb_overhead_runtime.py'
    current=digest(path)
    assert current in (request['before_adapter'],request['after_adapter']),'Unknown adapter; refusing overwrite'
    replacements=request.get('replacement_keys') or {'duckdb_overhead_runtime.py':request['adapter_key']}
    assert not set(replacements)-{'duckdb_overhead_runtime.py','duckdb_overhead_runner.py','duckdb_overhead_entry.py','duckdb_overhead_native_runtime.py','calibration.so','native-calibration.json'}
    pending_files={}
    s3=boto3.client('s3',region_name=cfg['region'])
    for name,key in replacements.items():
        sha=request.get('replacement_hashes',{}).get(name) or (request['after_adapter'] if name=='duckdb_overhead_runtime.py' else request['sources'][name])
        if (package/name).exists() and digest(package/name)==sha:continue
        if name in ('calibration.so','native-calibration.json','duckdb_overhead_native_runtime.py'):
            previous=request.get('before_native',{}).get(name)
            assert not (package/name).exists() or digest(package/name)==previous,'Unknown native calibration file'
        pending=root/('next-'+name)
        s3.download_file(cfg['bucket'],key,str(pending))
        assert digest(pending)==sha,'Downloaded implementation hash differs'
        if name.endswith('.py'):compile(pending.read_text(),str(pending),'exec')
        pending_files[name]=pending
    if pending_files:
        if cfg['role']=='server':subprocess.run(['systemctl','stop','sebs-overhead.service'],check=True)
        for name,pending in pending_files.items():pending.chmod(0o644);pending.replace(package/name)
        cfg['runtime_adapter_sha256']=request['after_adapter']
        cfg['runtime_sources_sha256']=request['sources']
        (root/'config.json').write_text(json.dumps(cfg,indent=2)+'\n')
    if cfg['role']=='server':subprocess.run(['systemctl','restart','sebs-overhead.service'],check=True)
    for name,sha in request['sources'].items():assert digest(package/name)==sha,'Core changed during revision'
    for name,sha in request.get('replacement_hashes',{}).items():assert digest(package/name)==sha,'Native/implementation file changed during revision'
    print(json.dumps({'role':cfg['role'],'status':'IMPLEMENTATION_READY','active_sources':request['sources'],
                      'adapter_sha256':digest(path),'benchmark_queries':0}),flush=True)
'''


def refresh(folder, thread_control=False, controls=False, operators=False, native_build=None, expressions=False, scan_paths=False):
    import boto3
    for settings in (folder/'runs').glob('*/settings.json'):
        outcome=settings.parent/'collected/status.json'
        if not outcome.exists() or read(outcome).get('state')!='complete':
            raise ValueError('Collect and inspect every recorded study before revision')
    plan,cf,s3=context(folder);stack=stack_info(cf,plan)
    if stack is None:raise ValueError('Owned diagnostic stack is missing')
    built=read(folder/'build/build-status.json');adapter=Path(__file__).with_name('duckdb_overhead_runtime.py')
    before=read(folder/'deployment-artifact.json')
    old_sources=before.get('sources',built['sources'])
    replacements={}
    if thread_control or controls or operators or expressions or scan_paths:
        replacements={name:Path(__file__).with_name(name) for name in ('duckdb_overhead_runner.py','duckdb_overhead_entry.py')}
    native_meta=None
    if native_build is not None:
        from .duckdb_overhead_native_build import FLAGS,verify
        status=read(native_build/'build-status.json')
        if status['state']!='complete' or status['image']!=built['base_image_id'] or status['flags']!=FLAGS:
            raise ValueError('Completed calibration build from the original image/flags required')
        if status['source_sha256']!=digest(Path(__file__).with_name('duckdb_overhead_native.c')):
            raise ValueError('Calibration C source changed since build')
        if digest(native_build/'calibration.so')!=status['library_sha256']:raise ValueError('Native library hash differs')
        verify(native_build/'calibration.so')
        metadata=native_build/'native-calibration.json'
        if metadata.exists() and read(metadata)!=status:raise ValueError('Native metadata changed')
        if not metadata.exists():save(metadata,status)
        replacements.update({'calibration.so':native_build/'calibration.so','native-calibration.json':metadata,
                             'duckdb_overhead_native_runtime.py':Path(__file__).with_name('duckdb_overhead_native_runtime.py')})
        native_meta={'build_dir':str(native_build.resolve()),'library_sha256':status['library_sha256'],
                     'files':{name:digest(path) for name,path in replacements.items() if name not in old_sources}}
    new_sources={name:digest(replacements[name]) if name in replacements else sha for name,sha in old_sources.items()}
    sha=digest(adapter)
    identity=hashlib.sha256(json.dumps({'adapter':sha,'sources':new_sources,'native':native_meta or before.get('native_calibration')},sort_keys=True).encode()).hexdigest()
    directory=folder/'runtime-revisions'/identity[:16];request_path=directory/'request.json'
    if request_path.exists():
        revision=read(request_path)
        if revision['after_adapter']!=sha:raise ValueError('Revision ID collision')
    else:
        if stack['StackStatus']!='UPDATE_COMPLETE':raise ValueError('Wait for UPDATE_COMPLETE before revision')
        if digest(Path(before['path']))!=before['sha256']:raise ValueError('Current artifact changed')
        directory.mkdir(parents=True,exist_ok=False)
        archive=directory/'deployment.zip';revised_zip(Path(before['path']),archive,adapter,old_sources,replacements)
        archive_sha=digest(archive)
        document=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
        if isinstance(document,str):document=json.loads(document)
        if document['Resources']['Function']['Properties']['Code']['S3Key']!=before['key']:
            raise ValueError('Live template code differs from current artifact')
        revision={'before_artifact':before,'after_artifact':{**before,'path':str(archive.resolve()),
                  'key':'artifacts/'+archive_sha+'.zip','sha256':archive_sha,'adapter_sha256':sha,
                  'sources':new_sources,'thread_control':thread_control or controls or operators or before.get('thread_control',False),
                  'controls':controls or operators or before.get('controls',False),
                  'operators':operators or expressions or before.get('operators',False),
                  'expressions':expressions or before.get('expressions',False),
                  'scan_paths':scan_paths or before.get('scan_paths',False),
                  **({'native_calibration':native_meta} if native_meta else {})},
                  'before_adapter':before['adapter_sha256'],'after_adapter':sha,'sources':new_sources,'before_sources':old_sources,
                  'manifest_sha256':built['manifest_sha256'],'adapter_key':'artifacts/runtime/'+sha+'.py',
                  'lambda_memory_mib':document['Resources']['Function']['Properties']['MemorySize']}
        revision['before_native']=before.get('native_calibration',{}).get('files',{})
        revision['replacement_hashes']={name:digest(path) for name,path in replacements.items()}
        revision['replacement_keys']={name:'artifacts/runtime/'+digest(path)+'-'+name
                                     for name,path in replacements.items()}
        revision['replacement_keys']['duckdb_overhead_runtime.py']=revision['adapter_key']
        save(directory/'before-template.json',document)
        document=json.loads(json.dumps(document))
        document['Resources']['Function']['Properties']['Code']['S3Key']=revision['after_artifact']['key']
        save(directory/'after-template.json',document);save(request_path,revision)
    after=revision['after_artifact']
    if digest(Path(after['path']))!=after['sha256']:raise ValueError('Revision ZIP changed')
    active=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
    if isinstance(active,str):active=json.loads(active)
    active_key=active['Resources']['Function']['Properties']['Code']['S3Key']
    if stack['StackStatus']=='UPDATE_COMPLETE':
        live=boto3.client('lambda',region_name=plan['region']).get_function_configuration(FunctionName=plan['function_name'])
        expected=(after if active_key==after['key'] else revision['before_artifact'])
        if (live['CodeSha256']!=base64.b64encode(bytes.fromhex(expected['sha256'])).decode()
                or live['MemorySize']!=revision['lambda_memory_mib'] or live['LastUpdateStatus']!='Successful'):
            raise ValueError('Live Lambda code/allocation drifted; no revision submitted')
    if stack['StackStatus']=='UPDATE_COMPLETE' and active_key==revision['before_artifact']['key'] and active_key!=after['key']:
        if (directory/'submitted.json').exists():raise ValueError('Revision update already submitted; inspect rollback/events before retrying')
        s3.upload_file(after['path'],plan['bucket'],after['key'])
        s3.upload_file(str(adapter),plan['bucket'],revision['adapter_key'])
        for name,path in replacements.items():
            s3.upload_file(str(path),plan['bucket'],revision['replacement_keys'][name])
        ready=folder/'readiness/latest.json'
        if ready.exists():save(ready,{**read(ready),'all_ready':False,'reason':'Runtime adapter revision'})
        save(directory/'submitted.json',{'recorded_before_api':True,'at':datetime.now(timezone.utc).isoformat()})
        cf.update_stack(StackName=stack['StackId'],TemplateBody=(directory/'after-template.json').read_text(),
            Capabilities=['CAPABILITY_IAM'],ClientRequestToken=plan['owner']+'-revision-'+identity[:16])
        print('Updating diagnostic Python implementation; existing TPC-H SQL, data, dependencies, VMs and allocations stay fixed.',flush=True)
    elif active_key not in (revision['before_artifact']['key'],after['key']):
        raise ValueError('Unexpected live code key; inspect before continuing')
    deadline=time.monotonic()+600
    while True:
        stack=stack_info(cf,plan);state=stack['StackStatus'];print('Stack:',state,flush=True)
        if state=='UPDATE_COMPLETE':
            current=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
            if isinstance(current,str):current=json.loads(current)
            if current['Resources']['Function']['Properties']['Code']['S3Key']==after['key']:break
            if time.monotonic()>deadline:raise RuntimeError('Lambda adapter update has not become visible; inspect events')
            time.sleep(3);continue
        if state not in ('UPDATE_IN_PROGRESS','UPDATE_COMPLETE_CLEANUP_IN_PROGRESS') or time.monotonic()>deadline:
            raise RuntimeError('Revision unresolved/failed; inspect status before retrying: '+state)
        time.sleep(10)
    active=cf.get_template(StackName=stack['StackId'],TemplateStage='Original')['TemplateBody']
    if isinstance(active,str):active=json.loads(active)
    if active['Resources']['Function']['Properties']['Code']['S3Key']!=after['key']:
        raise ValueError('Lambda revision did not apply')
    live=boto3.client('lambda',region_name=plan['region']).get_function_configuration(FunctionName=plan['function_name'])
    if (live['CodeSha256']!=base64.b64encode(bytes.fromhex(after['sha256'])).decode()
            or live['MemorySize']!=revision['lambda_memory_mib'] or live['LastUpdateStatus']!='Successful'):
        raise ValueError('Live Lambda code/allocation does not match the completed revision')
    # Persist the actual code revision before readiness can compare Lambda ZIPs.
    save(folder/'deployment-artifact.json',after)
    outputs={x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
    program=APPLY.replace('__REQUEST__',repr(revision))
    script="/opt/sebs-overhead/control/bin/python - <<'APPLY_ADAPTER'\n"+program+'\nAPPLY_ADAPTER\n'
    ssm=boto3.client('ssm',region_name=plan['region'])
    response=ssm.send_command(InstanceIds=[outputs['ServerId'],outputs['DriverId']],DocumentName='AWS-RunShellScript',
        Parameters={'commands':[script],'executionTimeout':['120']},TimeoutSeconds=120)
    command=response['Command']['CommandId'];save(directory/'vm-command.json',{'command_id':command})
    print('VM adapter command:',command,flush=True)
    pending={'server':outputs['ServerId'],'driver':outputs['DriverId']};deadline=time.monotonic()+150
    while pending and time.monotonic()<deadline:
        for role,instance in list(pending.items()):
            try:item=ssm.get_command_invocation(CommandId=command,InstanceId=instance)
            except ssm.exceptions.InvocationDoesNotExist:continue
            if item['Status'] in ('Pending','InProgress','Delayed'):continue
            save(directory/(role+'-result.json'),item)
            print(role,item['Status'],item.get('StandardOutputContent',''),item.get('StandardErrorContent',''),flush=True)
            if item['Status']!='Success':raise RuntimeError('Adapter application failed; inspect saved command, no SQL submitted')
            del pending[role]
        if pending:time.sleep(2)
    if pending:raise RuntimeError('Adapter application still unresolved; inspect command before SQL')
    save(directory/'complete.json',{'at':datetime.now(timezone.utc).isoformat(),'benchmark_queries':0})
    print('Diagnostic implementation updated on Lambda and both VMs. Run ready before measurements. No benchmark SQL executed.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    parser.add_argument('--thread-control',action='store_true',help='Install explicit 1/2-thread control and per-stage CPU timers')
    parser.add_argument('--controls',action='store_true',help='Install fixed CPU-only and minimal-request diagnostics')
    parser.add_argument('--operators',action='store_true',help='Install operator profiling, exposed topology and cgroup SQL deltas')
    parser.add_argument('--native-build',type=Path,help='Add one verified native calibration library; existing DuckDB wheels remain fixed')
    parser.add_argument('--expressions',action='store_true',help='Install equivalent modulo/bitmask/multiply SQL controls')
    parser.add_argument('--scan-paths',action='store_true',help='Install same-query Parquet versus materialized-memory control')
    args=parser.parse_args();refresh(args.state_dir,args.thread_control,args.controls,args.operators,args.native_build,args.expressions,args.scan_paths)


if __name__=='__main__':main()

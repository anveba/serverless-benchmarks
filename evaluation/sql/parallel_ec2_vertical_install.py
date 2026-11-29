"""Install and verify the frozen native package on the owned larger VM; no SQL."""
import hashlib
import json
from pathlib import Path
import shlex
import uuid
from zipfile import ZipFile

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_vertical_provision import context,owned_stack
from evaluation.sql.parallel_ec2_scale_replay import require_previous_runs
from evaluation.sql.parallel_ec2_s3 import require_idle
from evaluation.sql.parallel_ec2_cluster_install import health_matches,remote_program,DRIVER_PROBE

REMOTE=r'''
import fcntl,hashlib,json,os,subprocess,sys,time,urllib.request
from pathlib import Path
from zipfile import ZipFile
import boto3
root=Path(REQUEST['root']);root.mkdir(parents=True,exist_ok=True)
lock=(root/'.install-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
s3=boto3.client('s3',region_name=REQUEST['region'])
report={'installation':REQUEST['installation'],'status':'installing','phase':'artifacts','benchmark_queries_submitted':0}
try:
    marker=root/'installation.json'
    if marker.exists():assert json.loads(marker.read_text())['installation']==REQUEST['installation'],'Existing installation differs'
    else:marker.write_text(json.dumps({'installation':REQUEST['installation']}))
    for name,item in REQUEST['files'].items():
        target=root/name
        if not target.exists() or hashlib.sha256(target.read_bytes()).hexdigest()!=item['sha256']:
            s3.download_file(REQUEST['bucket'],item['key'],str(target))
        assert hashlib.sha256(target.read_bytes()).hexdigest()==item['sha256'],'Artifact differs'
    config=json.loads((root/'config.json').read_text())
    complete=root/'package.complete';report['phase']='package'
    if complete.exists():assert complete.read_text()==config['package_sha256'],'Existing package differs'
    else:
        with ZipFile(root/'package.zip') as archive:
            assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in archive.namelist()),'Unsafe package path'
            archive.extractall(root/'package')
        complete.write_text(config['package_sha256'])
    report['phase']='input-access'
    for item in config['input_objects']:
        head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Frozen input changed'
        if item.get('version_id'):assert head.get('VersionId')==item['version_id'],'Input version changed'
    report['phase']='allocation-inspect';sys.path.insert(0,str(root))
    from parallel_ec2_vertical_service import docker_command,activate
    report['inspections']={}
    memory_groups={}
    for profile in config['profiles']:memory_groups.setdefault(profile['container_memory_mib'],profile)
    for profile in memory_groups.values():
        name=profile['name']
        identity=json.loads(subprocess.check_output(docker_command(root,config,profile,inspect=True),text=True))
        assert identity['package_members_match'] and identity['package_sha256']==config['package_sha256'],'Package differs'
        assert identity['profile']==profile and identity['config_sha256']==REQUEST['health']['config_sha256'],'Profile/config identity differs'
        report['inspections'][name]=identity
    report['phase']='service';activate(root,config['profiles'][0]['name'])
    token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}));report['phase']='health'
    for attempt in range(60):
        try:
            req=urllib.request.Request('http://'+config['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
            with opener.open(req,timeout=3) as response:health=json.load(response)
            if health_matches(health,REQUEST['health']):break
        except Exception:pass
        if attempt==59:raise RuntimeError('Expected larger-VM health unavailable')
        time.sleep(2)
    model=sorted(set(line.split(':',1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines() if line.startswith('model name')))
    topology=[]
    for cpu in sorted(os.sched_getaffinity(0)):
        base=Path('/sys/devices/system/cpu')/('cpu'+str(cpu))/'topology'
        topology.append({'cpu':cpu,**{key:(base/key).read_text().strip() for key in ['core_id','physical_package_id','thread_siblings_list'] if (base/key).exists()}})
    report.update(status='ready',phase='ready',health=health,input_objects_verified=len(config['input_objects']),
                  host_cpu_models=model,host_cpu_topology=topology)
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error='Installation stopped; raw exception omitted; no SQL submitted')
finally:
    (root/'install-result.json').write_text(json.dumps(report,indent=2))
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],Body=json.dumps(report).encode())
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''


def config_and_health(plan,target,ip,members,hashes):
    profile=plan['profiles'][0]
    config={'owner':plan['owner'],'region':plan['region'],'server_ip':ip,'instance_id':target,
            'input':plan['input'],'input_objects':plan['input_objects'],'input_identity':canonical_sha(plan['input']),
            'profiles':plan['profiles'],'secret_id':plan['secret_id'],'container_image':plan['container_image'],
            'package_sha256':plan['package_sha256'],'package_members':members}
    health={'package_sha256':plan['package_sha256'],'package_members_match':True,'input_identity':config['input_identity'],
            'config_sha256':canonical_sha(config),'runtime_sha256':hashes['parallel_ec2_vertical_runtime.py'],
            'base_runtime_sha256':hashes['parallel_ec2_runtime.py'],'profile':profile,
            'threads':profile['threads'],'duckdb_memory_mb':profile['duckdb_memory_mb'],
            'cpu_max':str(profile['container_cpus']*100000)+' 100000',
            'memory_max':str(profile['container_memory_mib']*1024*1024),
            'duckdb':'2.0.0','available_profiles':[p['name'] for p in plan['profiles'] if p['container_memory_mib']==profile['container_memory_mib']]}
    return config,health


def install(scale,output,session=None):
    scale,output=Path(scale),Path(output);path=output/'installation.json'
    if path.exists():
        print('Installation already recorded. Use install-status; do not resubmit.');return read(path)
    plan,client=context(scale,output,session);stack=owned_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Require larger VM CREATE_COMPLETE')
    outputs={r['OutputKey']:r['OutputValue'] for r in stack['Outputs']};target,ip=outputs['InstanceId'],outputs['ServerIp']
    bootstrap=read(output/'bootstrap-status.json')
    if not bootstrap['all_ready'] or set(bootstrap['instances'])!={target}:raise ValueError('Require bootstrap READY for the owned larger VM')
    require_previous_runs(scale,client,'main');require_idle(Path(plan['foundation_dir']),client)
    for directory in (scale,Path(read(scale/'plan.json')['parent_dir'])):
        for state_path in (directory/'s3-diagnostics').glob('*/status.json'):
            state=read(state_path)
            if state['state']!='complete' or state['valid']!=state['total']:raise ValueError('A request diagnostic remains unresolved')
    package=(output/'package.zip').read_bytes()
    if hashlib.sha256(package).hexdigest()!=plan['package_sha256']:raise ValueError('Frozen package changed')
    with ZipFile(output/'package.zip') as archive:
        members={r.filename:hashlib.sha256(archive.read(r)).hexdigest() for r in archive.infolist() if not r.is_dir()}
    source=Path(__file__).parent
    files={name:(source/name).read_bytes() for name in ['parallel_ec2_runtime.py','parallel_ec2_vertical_runtime.py','parallel_ec2_vertical_service.py']}
    hashes={name:hashlib.sha256(body).hexdigest() for name,body in files.items()}
    config,health=config_and_health(plan,target,ip,members,hashes)
    files.update({'package.zip':package,'config.json':(json.dumps(config,indent=2)+'\n').encode()})
    installation=uuid.uuid4().hex
    prefix='artifacts/sql-parallel-vertical/'+plan['owner']+'/'+installation+'/'
    reports='reports/sql-parallel-vertical/'+plan['owner']+'/'+installation+'/'
    request={'owner':plan['owner'],'installation':installation,'root':'/opt/sebs-sql-vertical/'+plan['owner'],
             'region':plan['region'],'bucket':plan['artifact_bucket'],'report_key':reports+'server.json','health':health,
             'files':{name:{'key':prefix+name,'sha256':hashlib.sha256(body).hexdigest()} for name,body in files.items()}}
    manifest={'installation':installation,'secret_id':plan['secret_id'],
              'workers':[{'worker':1,'instance_id':target,'ip':ip,'health':health}]}
    files['manifest.json']=(json.dumps(manifest,indent=2)+'\n').encode()
    receipt={'state':'staging','installation':installation,'instance_id':target,'ip':ip,'bucket':plan['artifact_bucket'],
             'report_prefix':reports,'request':request,'manifest_key':prefix+'manifest.json',
             'manifest_sha256':hashlib.sha256(files['manifest.json']).hexdigest(),'benchmark_queries_submitted':0}
    with path.open('x') as stream:json.dump(receipt,stream,indent=2)
    for name,body in files.items():client('s3').put_object(Bucket=plan['artifact_bucket'],Key=prefix+name,Body=body)
    receipt['state']='submitting';save(path,receipt)
    command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',remote_program(REMOTE,request)])
    result=client('ssm').send_command(InstanceIds=[target],DocumentName='AWS-RunShellScript',
        Parameters={'commands':[command],'executionTimeout':['600']})
    receipt.update(state='submitted',command_id=result['Command']['CommandId']);save(path,receipt)
    print('Larger-VM installation submitted. Use install-status. Expected 2–4 minutes; no benchmark SQL submitted.')
    return receipt


def install_status(scale,output,session=None):
    output=Path(output);plan,client=context(scale,output,session);receipt=read(output/'installation.json')
    dispatch=client('ssm').get_command_invocation(CommandId=receipt['command_id'],InstanceId=receipt['instance_id'])
    print('Installation command:',dispatch['Status'])
    try:report=json.loads(client('s3').get_object(Bucket=receipt['bucket'],Key=receipt['request']['report_key'])['Body'].read())
    except Exception as error:
        if (getattr(error,'response',None) or {}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Installation readiness is not published yet.');return
    if report['installation']!=receipt['installation']:raise ValueError('Stale installation report')
    ready=report['status']=='ready' and health_matches(report['health'],receipt['request']['health'])
    save(output/'installation-status.json',{'all_ready':ready,'report':report})
    print('Larger-VM application:',report['status'],'phase:',report.get('phase'))
    if not ready:
        print('Error type:',report.get('error_type'));return
    probe=output/'driver-probe.json'
    if not probe.exists():
        request={'region':plan['region'],'bucket':receipt['bucket'],'manifest_key':receipt['manifest_key'],
                 'manifest_sha256':receipt['manifest_sha256'],'report_key':receipt['report_prefix']+'driver.json'}
        command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',remote_program(DRIVER_PROBE,request)])
        result=client('ssm').send_command(InstanceIds=[plan['driver_id']],DocumentName='AWS-RunShellScript',
            Parameters={'commands':[command],'executionTimeout':['180']})
        save(probe,{'command_id':result['Command']['CommandId'],'request':request})
        print('Private driver probe submitted; check install-status again in about 30 seconds. No SQL submitted.');return
    request=read(probe)['request']
    try:driver=json.loads(client('s3').get_object(Bucket=receipt['bucket'],Key=request['report_key'])['Body'].read())
    except Exception as error:
        if (getattr(error,'response',None) or {}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Private driver readiness pending.');return
    ready=(driver.get('installation')==receipt['installation'] and driver['status']=='ready'
           and health_matches(driver.get('workers',{}).get('1',{}).get('health'),receipt['request']['health']))
    save(output/'driver-readiness.json',{'all_ready':ready,'report':driver})
    print('Larger-VM application and private driver access ready:',ready)
    if not ready:print('Driver probe error:',driver.get('error_type'))

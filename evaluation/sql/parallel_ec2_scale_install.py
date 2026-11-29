"""Install the 32-worker extension, preserving the eight-worker service configuration."""
import hashlib
import inspect
import json
from pathlib import Path
import shlex
import uuid
from zipfile import ZipFile

from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_scale import extension_context, extension_stack
from evaluation.sql.parallel_ec2_cluster_replay import require_previous_runs
from evaluation.sql.parallel_ec2 import read, save
from evaluation.sql.parallel_ec2_s3 import require_idle


def cluster_context(directory,session=None):
    directory=Path(directory)
    plan=read(directory/'plan.json')
    plan,client=extension_context(Path(plan['parent_dir']),directory,session)
    return directory,plan,client


def owned_stack(cf,plan):
    return extension_stack(cf,plan)


def health_matches(health, expected):
    return (isinstance(health, dict) and health.get('status') == 'ready'
            and health.get('benchmark_queries_submitted') == 0
            and all(health.get(key) == value for key, value in expected.items()))


REMOTE_INSTALL = r'''
import fcntl,hashlib,json,shlex,subprocess,time,urllib.request
from pathlib import Path
from zipfile import ZipFile
import boto3
root=Path(REQUEST['root']);root.mkdir(parents=True,exist_ok=True)
lock=(root/'.install-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
report={'status':'installing','worker':REQUEST['worker'],'installation':REQUEST['installation'],
        'benchmark_queries_submitted':0,'phase':'artifacts'}
s3=boto3.client('s3',region_name=REQUEST['region'])
try:
    marker=root/'installation.json'
    if marker.exists():
        old=json.loads(marker.read_text())['installation']
        if old!=REQUEST['installation']:
            assert old==REQUEST.get('previous_installation'),'Different existing installation'
            previous=json.loads((root/'config.json').read_text())
            assert hashlib.sha256(json.dumps(previous,sort_keys=True,separators=(',',':')).encode()).hexdigest()==REQUEST['previous_config_sha256'],'Previous configuration differs'
            assert previous['package_sha256']==REQUEST['health']['package_sha256'],'Package substitution is forbidden'
            token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=previous['secret_id'])['SecretString']
            request=urllib.request.Request('http://'+previous['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
            with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=10) as response:previous_health=json.load(response)
            assert previous_health.get('status')=='ready' and all(previous_health.get(k)==v for k,v in REQUEST['previous_health'].items()),'Previous running service differs'
            unit=Path('/etc/systemd/system/sebs-sql-cluster.service')
            assert str(root) in unit.read_text(),'Previous unit is not owned'
            backup=root/'scale-backups'/REQUEST['installation'];backup.mkdir(parents=True,exist_ok=False)
            for name in ['config.json','installation.json','parallel_ec2_cluster_runtime.py','parallel_ec2_runtime.py','retired-service.json']:
                path=root/name
                if path.exists():(backup/name).write_bytes(path.read_bytes())
            (backup/'service.unit').write_bytes(unit.read_bytes())
            (backup/'health.json').write_text(json.dumps(previous_health))
            report['previous_service_backup']=str(backup)
            subprocess.run(['systemctl','stop','sebs-sql-cluster.service'],check=True)
            marker.write_text(json.dumps({'installation':REQUEST['installation'],'previous_installation':old,'backup':str(backup)}))
    else:marker.write_text(json.dumps({'installation':REQUEST['installation']}))
    for name,item in REQUEST['files'].items():
        target=root/name
        if not target.exists() or hashlib.sha256(target.read_bytes()).hexdigest()!=item['sha256']:
            s3.download_file(REQUEST['bucket'],item['key'],str(target))
        assert hashlib.sha256(target.read_bytes()).hexdigest()==item['sha256'],'Artifact differs'
    config=json.loads((root/'config.json').read_text())
    report['phase']='package'
    complete=root/'package.complete'
    if complete.exists():assert complete.read_text()==config['package_sha256'],'Existing package differs'
    else:
        with ZipFile(root/'package.zip') as bundle:
            assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in bundle.namelist()),'Unsafe ZIP member'
            bundle.extractall(root/'package')
        complete.write_text(config['package_sha256'])
    report['phase']='input-access'
    for item in config['input_objects']:
        for attempt in range(15):
            try:
                head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
                break
            except Exception as error:
                if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('403','AccessDenied') or attempt==14:raise
                time.sleep(2)
        assert head['ContentLength']==item['bytes'] and head['ETag']==item['etag'],'Input changed'
        if item.get('version_id'):assert head.get('VersionId')==item['version_id'],'Input version changed'
    report['phase']='inspect'
    image=config['container_image']
    assert subprocess.run(['docker','image','inspect',image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0,'Bootstrap image missing'
    name='sebs-sql-cluster'
    base=['docker','run','--rm','--platform','linux/amd64','--network','host',
        '--memory',str(config['settings']['memory'])+'m','--memory-swap',str(config['settings']['memory'])+'m','--cpus','2',
        '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
        '-e','AWS_DEFAULT_REGION='+config['region'],
        '--mount','type=bind,src='+str(root)+',dst='+str(root)+',readonly','-w',str(root/'package')]
    command=[image,str(root/'parallel_ec2_cluster_runtime.py'),'--root',str(root)]
    identity=json.loads(subprocess.check_output(base+command+['--inspect'],text=True))
    assert all(identity.get(k)==v for k,v in REQUEST['health'].items()),'Runtime/config identity differs'
    report['phase']='service'
    unit_path=Path('/etc/systemd/system/sebs-sql-cluster.service')
    if unit_path.exists():assert str(root) in unit_path.read_text(),'A foreign stage service already exists'
    existing=subprocess.run(['docker','inspect','--format','{{ index .Config.Labels "sebs.sql.cluster.owner" }}',name],text=True,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
    if existing.returncode==0:assert existing.stdout.strip()==REQUEST['owner'],'A foreign stage container already exists'
    if REQUEST['worker']==1 and not (root/'retired-service.json').exists():
        # Release the old single-query container's allocation; preserve its unit/files.
        old=subprocess.run(['systemctl','is-active','--quiet','sebs-parallel.service']).returncode==0
        (root/'retired-service.json').write_text(json.dumps({'unit':'sebs-parallel.service','was_active':old}))
        if old:subprocess.run(['systemctl','stop','sebs-parallel.service'],check=True)
    run=base[:3]+['--name',name,'--label','sebs.sql.cluster.owner='+REQUEST['owner']]+base[3:]+command
    unit='[Unit]\nDescription=Owned SeBS SQL stage worker\nAfter=docker.service network-online.target\nRequires=docker.service\n[Service]\nRestart=on-failure\nRestartSec=3\nExecStartPre=-/usr/bin/docker rm -f '+name+'\nExecStart='+shlex.join(run)+'\nExecStop=/usr/bin/docker stop '+name+'\n[Install]\nWantedBy=multi-user.target\n'
    unit_path.write_text(unit)
    subprocess.run(['systemctl','daemon-reload'],check=True)
    subprocess.run(['systemctl','enable','--now','sebs-sql-cluster.service'],check=True)
    report['phase']='health'
    token=boto3.client('secretsmanager',region_name=config['region']).get_secret_value(SecretId=config['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for attempt in range(60):
        try:
            request=urllib.request.Request('http://'+config['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
            with opener.open(request,timeout=3) as response:health=json.load(response)
            if health_matches(health,REQUEST['health']):break
        except Exception:pass
        if attempt==59:raise RuntimeError('Expected worker health identity unavailable')
        time.sleep(2)
    report.update(status='ready',phase='ready',health=health,input_objects_verified=len(config['input_objects']))
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error='Installation stopped; raw exception omitted; no SQL submitted')
finally:
    (root/'install-result.json').write_text(json.dumps(report,indent=2))
    s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],Body=json.dumps(report,indent=2).encode())
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''

DRIVER_PROBE = r'''
import hashlib,json,urllib.request
import boto3
s3=boto3.client('s3',region_name=REQUEST['region'])
body=s3.get_object(Bucket=REQUEST['bucket'],Key=REQUEST['manifest_key'])['Body'].read()
assert hashlib.sha256(body).hexdigest()==REQUEST['manifest_sha256'],'Driver manifest differs'
manifest=json.loads(body)
report={'installation':manifest['installation'],'status':'checking','workers':{},'benchmark_queries_submitted':0}
try:
    token=boto3.client('secretsmanager',region_name=REQUEST['region']).get_secret_value(SecretId=manifest['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for item in manifest['workers']:
        request=urllib.request.Request('http://'+item['ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(request,timeout=10) as response:health=json.load(response)
        assert health_matches(health,item['health']),'Private worker identity differs'
        report['workers'][str(item['worker'])]={'instance_id':item['instance_id'],'health':health}
    report['status']='ready'
except BaseException as error:
    report.update(status='failed',error_type=type(error).__name__,error='Driver-to-worker readiness failed; no SQL submitted')
s3.put_object(Bucket=REQUEST['bucket'],Key=REQUEST['report_key'],Body=json.dumps(report,indent=2).encode())
print(json.dumps(report),flush=True)
if report['status']!='ready':raise SystemExit(1)
'''


def remote_program(script, request):
    return ('import json\nREQUEST=json.loads(' + repr(json.dumps(request)) + ')\n'
            + inspect.getsource(health_matches) + '\n' + script)


def worker_config(plan, index, instance_id, ip, members):
    return {'region':plan['region'],'input':plan['input'],'input_objects':plan['input_objects'],
            'settings':{**plan['allocation'],'profile':False,'s3-accounting':False},
            'package_sha256':plan['package_sha256'],'package_members':members,
            'input_identity':canonical_sha(plan['input']),'worker_index':index,'instance_id':instance_id,
            'server_ip':ip,'secret_id':plan['secret_id'],'container_image':plan['container_image'],
            'stage_prefix':plan['stage_prefix'],'max_workers':plan['max_workers']}


def expected_health(config, runtime_sha, base_sha):
    return {'package_sha256':config['package_sha256'],'package_members_match':True,
            'input_identity':config['input_identity'],'worker':config['worker_index'],
            'max_workers':config['max_workers'],'stage_prefix':config['stage_prefix'],
            'threads':config['settings']['threads'],'duckdb_memory_mb':config['settings']['duckdb-memory-mb'],
            'config_sha256':canonical_sha(config),'runtime_sha256':runtime_sha,'base_runtime_sha256':base_sha,
            'profile':False,'s3_accounting':False,'duckdb':'2.0.0'}


def install(directory, session=None):
    directory, plan, client = cluster_context(directory, session)
    receipt_path=directory/'installation.json'
    if receipt_path.exists():
        print('Installation already recorded. Use install-status; do not resubmit.')
        return read(receipt_path)
    stack=owned_stack(client('cloudformation'),plan)
    if not stack or stack['StackStatus']!='CREATE_COMPLETE':raise ValueError('Wait for CREATE_COMPLETE')
    outputs={item['OutputKey']:item['OutputValue'] for item in stack['Outputs']}
    ids=[outputs['Worker'+str(i)+'Id'] for i in range(1,plan['max_workers']+1)]
    bootstrap=read(directory/'bootstrap-status.json')
    if (not bootstrap['all_ready'] or set(bootstrap['instances'])!=set(ids)
            or ids[0]!=plan['server_id'] or len(set(ids))!=plan['max_workers']):
        raise ValueError('Require current bootstrap READY for all owned workers')
    require_idle(Path(plan['foundation_dir']),client)
    require_previous_runs(Path(plan['parent_dir']),client,'main')
    for path in (Path(plan['parent_dir'])/'s3-diagnostics').glob('*/status.json'):
        state=read(path)
        if state['state']!='complete' or state['valid']!=state['total']:
            raise ValueError('Parent request diagnostic is unresolved')
    previous_installation=read(Path(plan['parent_dir'])/'installation.json')
    previous_workers={r['worker']:r for r in previous_installation['workers']}
    if set(previous_workers)!=set(range(1,9)):raise ValueError('Expected exactly eight previous worker records')
    archive=directory/'package.zip'
    package=archive.read_bytes()
    if hashlib.sha256(package).hexdigest()!=plan['package_sha256']:raise ValueError('Frozen package differs')
    with ZipFile(archive) as bundle:
        members={item.filename:hashlib.sha256(bundle.read(item)).hexdigest() for item in bundle.infolist() if not item.is_dir()}
    root=Path(__file__).parent
    runtime=(root/'parallel_ec2_cluster_runtime.py').read_bytes()
    base=(root/'parallel_ec2_runtime.py').read_bytes()
    installation=uuid.uuid4().hex
    prefix='artifacts/sql-parallel-cluster/'+plan['owner']+'/'+installation+'/'
    reports='reports/sql-parallel-cluster/'+plan['owner']+'/'+installation+'/'
    receipt={'installation':installation,'state':'staging','bucket':plan['artifact_bucket'],'prefix':prefix,
             'reports':reports,'commands':{},'workers':[],'benchmark_queries_submitted':0}
    files={'package.zip':package,'parallel_ec2_cluster_runtime.py':runtime,'parallel_ec2_runtime.py':base}
    remote_root='/opt/sebs-sql-cluster/'+plan['owner']
    for index,instance_id in enumerate(ids,1):
        ip=outputs['Worker'+str(index)+'Ip']
        config=worker_config(plan,index,instance_id,ip,members)
        name='config-'+str(index)+'.json'
        files[name]=(json.dumps(config,indent=2)+'\n').encode()
        health=expected_health(config,hashlib.sha256(runtime).hexdigest(),hashlib.sha256(base).hexdigest())
        request={'owner':plan['owner'],'installation':installation,'worker':index,'region':plan['region'],
                 'bucket':plan['artifact_bucket'],'root':remote_root,'health':health,
                 'report_key':reports+'worker-'+str(index)+'.json','files':{}}
        for target,source in [('package.zip','package.zip'),('parallel_ec2_cluster_runtime.py','parallel_ec2_cluster_runtime.py'),
                              ('parallel_ec2_runtime.py','parallel_ec2_runtime.py'),('config.json',name)]:
            request['files'][target]={'key':prefix+source,'sha256':hashlib.sha256(files[source]).hexdigest()}
        if index<=8:
            old=previous_workers[index]
            if old['instance_id']!=instance_id or old['ip']!=ip:raise ValueError('Reused worker identity differs')
            request.update(previous_installation=previous_installation['installation'],
                           previous_config_sha256=old['health']['config_sha256'],previous_health=old['health'])
        receipt['workers'].append({'worker':index,'instance_id':instance_id,'ip':ip,'health':health,'request':request})
    manifest={'installation':installation,'secret_id':plan['secret_id'],
              'workers':[{key:item[key] for key in ['worker','instance_id','ip','health']} for item in receipt['workers']]}
    files['manifest.json']=(json.dumps(manifest,indent=2)+'\n').encode()
    receipt['manifest_key']=prefix+'manifest.json'
    receipt['manifest_sha256']=hashlib.sha256(files['manifest.json']).hexdigest()
    with receipt_path.open('x') as stream:json.dump(receipt,stream,indent=2)
    for name,body in files.items():client('s3').put_object(Bucket=plan['artifact_bucket'],Key=prefix+name,Body=body)
    receipt['state']='dispatching';save(receipt_path,receipt)
    for item in receipt['workers']:
        program=remote_program(REMOTE_INSTALL,item['request'])
        command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
        result=client('ssm').send_command(InstanceIds=[item['instance_id']],DocumentName='AWS-RunShellScript',
            Parameters={'commands':[command],'executionTimeout':['600']})
        receipt['commands'][str(item['worker'])]=result['Command']['CommandId']
        save(receipt_path,receipt)
        print('Worker',item['worker'],'installation submitted.')
    receipt['state']='submitted';save(receipt_path,receipt)
    print('Use install-status. Expected 2–5 minutes. No SQL submitted; previous eight-worker configurations are backed up before refreshing their services.')
    return receipt


def install_status(directory, session=None):
    directory,plan,client=cluster_context(directory,session)
    receipt=read(directory/'installation.json')
    results={}
    for item in receipt['workers']:
        index=str(item['worker'])
        command=receipt['commands'].get(index)
        if not command:
            print('Worker',index,'dispatch not recorded; inspect installation.json, do not resubmit.');continue
        try:
            dispatched=client('ssm').get_command_invocation(CommandId=command,InstanceId=item['instance_id'])
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
            print('Worker',index,'dispatch pending.');continue
        print('Worker',index,'dispatch:',dispatched['Status'])
        try:
            body=client('s3').get_object(Bucket=receipt['bucket'],Key=item['request']['report_key'])['Body'].read()
        except Exception as error:
            if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
            print('  Readiness not yet published.');continue
        report=json.loads(body)
        if report.get('installation')!=receipt['installation']:raise ValueError('Stale worker readiness report')
        results[index]=report
        print('  Stage service:',report['status'],'phase:',report.get('phase'))
        if report['status']=='failed':print('  Error type:',report.get('error_type'))
        if report['status']=='ready' and not health_matches(report['health'],item['health']):raise ValueError('Worker identity differs')
    all_ready=len(results)==plan['max_workers'] and all(r['status']=='ready' for r in results.values())
    save(directory/'installation-status.json',{'all_ready':all_ready,'installation':receipt['installation'],'workers':results})
    if not all_ready:
        print('All worker applications ready:',False,'; no SQL submitted.');return
    probe=directory/'driver-probe.json'
    if not probe.exists():
        request={'region':plan['region'],'bucket':receipt['bucket'],'manifest_key':receipt['manifest_key'],
                 'manifest_sha256':receipt['manifest_sha256'],'report_key':receipt['reports']+'driver.json'}
        program=remote_program(DRIVER_PROBE,request)
        command=shlex.join(['/opt/sebs-overhead/control/bin/python','-c',program])
        result=client('ssm').send_command(InstanceIds=[plan['driver_id']],DocumentName='AWS-RunShellScript',
            Parameters={'commands':[command],'executionTimeout':['180']})
        save(probe,{'command_id':result['Command']['CommandId'],'request':request})
        print('Private driver-to-worker probe submitted; run install-status again in about 30 seconds. No SQL submitted.');return
    recorded=read(probe)
    try:
        dispatch=client('ssm').get_command_invocation(CommandId=recorded['command_id'],InstanceId=plan['driver_id'])
        print('Private driver probe dispatch:',dispatch['Status'])
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code')!='InvocationDoesNotExist':raise
        print('Private driver probe dispatch pending.')
    try:
        body=client('s3').get_object(Bucket=receipt['bucket'],Key=recorded['request']['report_key'])['Body'].read()
    except Exception as error:
        if getattr(error,'response',{}).get('Error',{}).get('Code') not in ('NoSuchKey','404'):raise
        print('Private driver readiness pending; no SQL submitted.');return
    report=json.loads(body)
    if report.get('installation')!=receipt['installation']:raise ValueError('Stale driver report')
    ready=report['status']=='ready' and len(report['workers'])==plan['max_workers']
    if ready:
        for item in receipt['workers']:
            if not health_matches(report['workers'][str(item['worker'])]['health'],item['health']):raise ValueError('Driver sees different worker identity')
    save(directory/'driver-readiness.json',{'all_ready':ready,'report':report})
    print('All worker applications and private driver access ready:',ready)
    if not ready:print('Driver probe:',report.get('error_type'),report.get('error'))
    print('Benchmark queries submitted: 0')

"""Read existing EC2 guest/container topology. No SQL, deployment, or configuration changes."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from .duckdb_overhead_aws import context, stack_info
from .duckdb_overhead_replay import read, save


SNAPSHOT = r'''
import json,os
from pathlib import Path

def text(path):
    try:return Path(path).read_text().strip()
    except OSError:return None

def snapshot():
    try:affinity=sorted(os.sched_getaffinity(0))
    except (AttributeError,OSError):affinity=None
    cpus=[]
    for path in sorted(Path('/sys/devices/system/cpu').glob('cpu[0-9]*')):
        number=int(path.name[3:])
        if affinity is not None and number not in affinity:continue
        cpus.append({'cpu':number,**{name:text(path/'topology'/name) for name in (
            'physical_package_id','core_id','thread_siblings_list','core_siblings_list')}})
    models=[]
    for line in (text('/proc/cpuinfo') or '').splitlines():
        if line.startswith('model name'):
            model=line.split(':',1)[1].strip()
            if model not in models:models.append(model)
    limits={name:text('/sys/fs/cgroup/'+name) for name in (
        'cpu.max','cpu.stat','cpuset.cpus.effective','cpuset.mems.effective','memory.max')}
    return {'visible_logical_cpus':os.cpu_count(),'affinity':affinity,'cpu_models':models,
            'guest_topology':cpus,'cgroup':limits,
            'scope':'Exposed guest topology, not proof of underlying host placement or CPU entitlement'}
'''


GUEST = SNAPSHOT + r'''
import subprocess
cfg=json.loads(Path('/opt/sebs-overhead/config.json').read_text())
report={'role':cfg['role'],'host':snapshot(),'benchmark_queries':0}
if cfg['role']=='server':
    inspect=subprocess.run(['docker','inspect','sebs-duckdb-diagnostic'],check=True,capture_output=True,text=True)
    item=json.loads(inspect.stdout)[0]
    report['container_limits']={k:item['HostConfig'].get(k) for k in (
        'NanoCpus','CpuQuota','CpuPeriod','CpusetCpus','CpusetMems','Memory','MemorySwap')}
    report['container_running']=item['State']['Running']
    program=__SNAPSHOT__+'\nprint(json.dumps(snapshot()))\n'
    inside=subprocess.run(['docker','exec','sebs-duckdb-diagnostic','/var/lang/bin/python','-c',program],
                          check=True,capture_output=True,text=True)
    report['container']=json.loads(inside.stdout)
print(json.dumps(report))
'''


def collect(folder):
    import boto3
    plan,cf,_=context(folder);stack=stack_info(cf,plan)
    if stack is None or stack['StackStatus']!='UPDATE_COMPLETE':
        raise ValueError('Existing owned stack must be UPDATE_COMPLETE')
    outputs={x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}
    ids=[outputs['ServerId'],outputs['DriverId']]
    ec2=boto3.client('ec2',region_name=plan['region'])
    instances=[i for r in ec2.describe_instances(InstanceIds=ids)['Reservations'] for i in r['Instances']]
    metadata={i['InstanceId']:{k:i.get(k) for k in ('InstanceId','InstanceType','CpuOptions','Placement','State')}
              for i in instances}
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory=folder/'topology'/stamp
    save(directory/'ec2.json',metadata)
    program=GUEST.replace('__SNAPSHOT__',repr(SNAPSHOT))
    script="python3 - <<'SEBS_READ_TOPOLOGY'\n"+program+'\nSEBS_READ_TOPOLOGY\n'
    ssm=boto3.client('ssm',region_name=plan['region'])
    save(directory/'request.json',{'instance_ids':ids,'scope':'Read-only CPU/container inspection; no SQL'})
    command=ssm.send_command(InstanceIds=ids,DocumentName='AWS-RunShellScript',
        Parameters={'commands':[script],'executionTimeout':['60']},TimeoutSeconds=60)['Command']['CommandId']
    save(directory/'command.json',{'command_id':command})
    print('Read-only topology command:',command,flush=True)
    pending={'server':ids[0],'driver':ids[1]};reports={};deadline=time.monotonic()+120
    while pending and time.monotonic()<deadline:
        for role,instance in list(pending.items()):
            try:result=ssm.get_command_invocation(CommandId=command,InstanceId=instance)
            except ssm.exceptions.InvocationDoesNotExist:continue
            if result['Status'] in ('Pending','InProgress','Delayed'):continue
            save(directory/(role+'-command.json'),result)
            if result['Status']!='Success':raise RuntimeError('Topology inspection failed; inspect '+str(directory))
            report=json.loads(result['StandardOutputContent']);reports[role]=report
            save(directory/(role+'.json'),report)
            print(role,'AWS CPU options:',json.dumps(metadata[instance].get('CpuOptions')),flush=True)
            for name in ('host','container'):
                if name not in report:continue
                data=report[name]
                print(name,'affinity:',data['affinity'],'topology:',json.dumps(data['guest_topology']),flush=True)
                print(name,'CPU limit:',data['cgroup'].get('cpu.max'),'model:',data['cpu_models'],flush=True)
            if 'container_limits' in report:print('Container limits:',json.dumps(report['container_limits']),flush=True)
            del pending[role]
        if pending:time.sleep(2)
    if pending:raise RuntimeError('Inspection still unresolved; preserve command ID and inspect '+str(directory))
    save(directory/'summary.json',{'ec2':metadata,'reports':reports,'benchmark_queries':0})
    save(folder/'topology/latest.json',{'directory':str(directory),'complete':True})
    print('Saved:',directory)
    print('No SQL, Lambda invocations, installations or cloud configuration changes. Lambda topology is not collected by this step.')


def readiness_topology(folder):
    latest=read(folder/'readiness/latest.json')
    if not latest.get('all_ready'):raise ValueError('Run readiness after the topology revision first')
    directory=Path(latest['directory']);report=read(directory/'driver.json')
    runtimes={'ec2':report['service_health']['runtime'],'lambda':report['lambda_noop']['runtime']}
    if not all('guest_topology' in runtime['hardware'] for runtime in runtimes.values()):
        raise ValueError('Readiness predates topology instrumentation; update and run ready first')
    for runtime in runtimes.values():
        processors=runtime['hardware'].get('proc_processors',[])
        if any(not {'cpu family','model','stepping'}.issubset(p) for p in processors):
            raise ValueError('Saved readiness predates CPU identity collection; refresh the adapter and run ready first')
    for name,runtime in runtimes.items():
        info=runtime['hardware']
        print(name,'model:',info['cpu_model'],'affinity:',info['affinity'],'cpu.max:',runtime.get('cpu.max'))
        print(name,'guest topology:',json.dumps(info['guest_topology']))
        print(name,'proc topology:',json.dumps(info['proc_processors']))
    target=folder/'topology'/('readiness-'+directory.name+'.json')
    save(target,{'readiness_directory':str(directory),'runtimes':runtimes,
                 'scope':'Exposed topology; Lambda physical-host core sharing is not established'})
    print('Saved:',target)
    print('Local saved readiness only; no SQL, AWS calls or configuration changes.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    parser.add_argument('--readiness',action='store_true',help='Print EC2/Lambda topology from the latest saved readiness; no AWS calls')
    args=parser.parse_args()
    if args.readiness:readiness_topology(args.state_dir)
    else:collect(args.state_dir)


if __name__=='__main__':main()

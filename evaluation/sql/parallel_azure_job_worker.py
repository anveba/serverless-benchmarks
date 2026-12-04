"""Driver jobs: native SeBS Functions or shared native plans on private VM workers."""
from datetime import datetime,timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event,Thread
import time
import urllib.request



def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    temporary=path.with_suffix(path.suffix+'.tmp');temporary.write_text(json.dumps(value,indent=2)+'\n');temporary.replace(path)


def run(folder):
    from azure.identity import ManagedIdentityCredential
    from azure.storage.blob import BlobServiceClient
    folder=Path(folder);settings=json.loads((folder/'settings.json').read_text())
    lock=(folder.parent/'.active-lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if (folder/'submission.json').exists():raise ValueError('Job submission recorded; no automatic resubmission')
    save(folder/'submission.json',{'started_at':time.time(),'automatic_retries':False})
    state={'state':'starting','started_at':datetime.now(timezone.utc).isoformat(),'sql_query_retries':False}
    save(folder/'driver-status.json',state)
    client=BlobServiceClient('https://'+settings['code_account']+'.blob.core.windows.net',credential=ManagedIdentityCredential())
    sent={}
    def upload():
        for path in folder.rglob('*'):
            if not path.is_file() or path.suffix not in ('.json','.jsonl','.log','.md'):continue
            if path.name in ('attachment.json','config.json','settings.json'):continue
            relative=str(path.relative_to(folder))
            body=path.read_bytes()
            if path.suffix=='.jsonl':body=body[:body.rfind(b'\n')+1]
            signature=hashlib.sha256(body).hexdigest()
            if sent.get(relative)==signature:continue
            client.get_blob_client('reports',settings['report_prefix']+relative).upload_blob(body,overwrite=True)
            sent[relative]=signature
    try:
        if settings['mode']=='native':
            for name,expected in settings.get('source_members',{}).items():
                if hashlib.sha256((Path('/study/repo')/name).read_bytes()).hexdigest()!=expected:raise ValueError('Native coordinator source changed')
            args=[sys.executable,'-m','sebs.cli','experiment','invoke','sql-parallel','--config',str(folder/'config.json'),
                '--attachment',str(folder/'attachment.json'),'--output-dir',str(folder/'output')]
            if settings.get('check_only'):args.append('--attachment-check-only')
            with (folder/'native.log').open('w') as log:
                process=subprocess.Popen(args,stdout=log,stderr=subprocess.STDOUT)
                deadline=time.monotonic()+settings.get('wall_timeout_s',1800)
                while process.poll() is None:
                    try:upload()
                    except Exception as error:print('Progress upload:',type(error).__name__,flush=True)
                    if time.monotonic()>=deadline:
                        process.kill();process.wait();raise TimeoutError('Native wall-time limit')
                    time.sleep(5)
                result=process.wait()
            native=folder/'output/sql-parallel/status.json'
            if result or (not settings.get('check_only') and (not native.exists() or json.loads(native.read_text()).get('state')!='complete')):raise RuntimeError('Native SeBS job failed; inspect preserved log; no retry')
        elif settings['mode']=='native-cohort':native_cohort(folder,settings,upload)
        elif settings['mode']=='vm':vm_run(folder,settings,upload)
        else:raise ValueError('Unsupported driver job')
        state['state']='complete'
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Inspect saved outcomes; no query retried')
    finally:
        state['finished_at']=datetime.now(timezone.utc).isoformat();save(folder/'driver-status.json',state)
        upload()
    return state


class MonitoringThrottled(RuntimeError):
    """Transient monitoring failure; no SQL should be resubmitted."""


def native_metric_totals(raw,names):
    import math
    result={}
    for name in names:
        matches=[m for m in raw.get('value',[]) if m.get('name',{}).get('value')==name]
        if len(matches)==1 and matches[0].get('errorCode')=='Throttled':
            raise MonitoringThrottled('Azure Monitor throttled a metric')
        if len(matches)!=1 or matches[0].get('errorCode','Success')!='Success':raise ValueError('Native metric unavailable')
        series=matches[0].get('timeseries',[])
        if len(series)!=1:raise ValueError('Unexpected metric dimensions')
        points=series[0].get('data',[])
        if len({p['timeStamp'] for p in points})!=len(points):raise ValueError('Duplicate native metric timestamp')
        values=[v['total'] for v in points if v.get('total') is not None]
        if not values or any(type(v) not in (float,int) or v<0 or not math.isfinite(v) for v in values):raise ValueError('Native metric values unavailable')
        result[name]=sum(values)
    if any(result[n]!=0 for n in names[2:]):raise ValueError('Unexpected always-ready usage')
    return result


def native_cohort(folder,settings,upload):
    """Attribute cumulative native-meter deltas only after prior usage closes."""
    from azure.identity import ManagedIdentityCredential
    import math
    from urllib.parse import urlencode
    for name,expected in settings['source_members'].items():
        if hashlib.sha256((Path('/study/repo')/name).read_bytes()).hexdigest()!=expected:raise ValueError('Native coordinator source changed')
    base=json.loads((folder/'config.json').read_text());attachment=json.loads((folder/'attachment.json').read_text())
    windows=[];anchor=settings['meter_anchor_unix']
    names=('OnDemandFunctionExecutionCount','OnDemandFunctionExecutionUnits','AlwaysReadyFunctionExecutionCount','AlwaysReadyFunctionExecutionUnits','AlwaysReadyUnits')
    identity=ManagedIdentityCredential();opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def heartbeat():
        guard=json.loads(Path('/study/watchdog.json').read_text());hard=datetime.fromisoformat(guard['hard_stop_utc']).timestamp()
        if time.time()>=hard-60:raise TimeoutError('Study cleanup deadline approaching')
        guard['lease_until_utc']=datetime.fromtimestamp(min(hard,time.time()+3600),timezone.utc).isoformat()
        save(Path('/study/lease.json'),guard)
    def meters(label,attempt):
        heartbeat();now=time.time()
        stamp=lambda t:datetime.fromtimestamp(t,timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        query=urlencode({'api-version':'2023-10-01','metricnames':','.join(names),'aggregation':'Total','interval':'PT1M','timespan':stamp(anchor)+'/'+stamp(math.ceil(now/60)*60)})
        uri='https://management.azure.com'+attachment['app_id']+'/providers/Microsoft.Insights/metrics?'+query
        token=identity.get_token('https://management.azure.com/.default').token
        try:
            with opener.open(urllib.request.Request(uri,headers={'Authorization':'Bearer '+token}),timeout=60) as response:raw=json.load(response)
        except urllib.error.HTTPError as error:
            if error.code in (429,503):raise MonitoringThrottled('Azure Monitor temporarily unavailable') from error
            raise
        save(folder/'meter-polls'/(label+'-'+str(attempt).zfill(2)+'.json'),raw)
        return native_metric_totals(raw,names)
    previous=None;stable=0
    for attempt in range(24):
        try:baseline=meters('baseline',attempt)
        except MonitoringThrottled:
            previous=None;stable=0;upload();time.sleep(60);continue
        if baseline[names[0]]>settings['baseline_expected_executions']:raise ValueError('Unexpected prior Function executions')
        stable=stable+1 if baseline[names[0]]==settings['baseline_expected_executions'] and baseline==previous else 0
        if stable>=2:break
        previous=baseline;upload();time.sleep(60)
    else:raise TimeoutError('Prior Function usage did not close; no billing-cell query submitted')
    save(folder/'meter-baseline.json',{'anchor_unix':anchor,'totals':baseline,'checked_at':time.time()})
    for index,cell in enumerate(settings['cells']):
        target=folder/('cell-'+str(index).zfill(2));target.mkdir()
        config=json.loads(json.dumps(base));options=config['experiments']['sql-parallel']
        options.update(queries=[cell['query']],workers=[cell['workers']],variants=[{'mode':cell['mode'],'workers':cell['workers']}])
        options.update(repetitions=3,profile=False,**{'blob-accounting':False})
        save(target/'config.json',config);heartbeat()
        record=dict(cell,request_begin_unix=time.time(),state='running',before_meters=baseline)
        windows.append(record);save(folder/'meter-windows.json',windows);upload()
        args=[sys.executable,'-m','sebs.cli','experiment','invoke','sql-parallel','--config',str(target/'config.json'),
              '--attachment',str(folder/'attachment.json'),'--output-dir',str(target/'output')]
        with (target/'native.log').open('w') as log:
            process=subprocess.Popen(args,stdout=log,stderr=subprocess.STDOUT)
            while process.poll() is None:
                heartbeat();upload();time.sleep(5)
            result=process.wait()
        output=target/'output/sql-parallel';status=output/'status.json'
        record['request_end_unix']=time.time()
        if result or not status.exists() or json.loads(status.read_text()).get('state')!='complete':
            record['state']='failed';save(folder/'meter-windows.json',windows)
            raise RuntimeError('Billing cell failed; no query retried')
        tasks=json.loads((output/'tasks.json').read_text());expected=len(tasks)
        target_count=baseline[names[0]]+expected;last=None;stable=0
        for attempt in range(24):
            try:
                current=meters('cell-'+str(index).zfill(2),attempt)
            except MonitoringThrottled:
                # Retry only the read-only monitoring poll. Never rerun a query.
                last=None;stable=0;upload();time.sleep(60);continue
            if current[names[0]]>target_count:raise ValueError('Extra Function executions contaminated isolated billing cell')
            stable=stable+1 if current[names[0]]==target_count and current==last else 0
            if stable>=2:break
            last=current;upload();time.sleep(60)
        else:raise TimeoutError('Native billing usage did not close; no further cell submitted')
        record.update(state='complete',expected_executions=expected,after_meters=current,
          meter_delta={n:current[n]-baseline[n] for n in names},closed_at_unix=time.time(),closure_rule='All executions reconciled; native totals stable over two additional 60-second polls; next cell starts only afterward')
        baseline=current;save(folder/'meter-windows.json',windows);upload()


def vm_run(folder,settings,upload):
    from azure.identity import ManagedIdentityCredential
    from azure.storage.blob import BlobServiceClient
    from parallel_ec2_cluster_worker import Stages,NoRedirect,health
    from sebs.experiments.sql_parallel import parallel_query
    from sebs.experiments.sql_attachment import FrozenSqlBenchmark
    token=os.environ['SEBS_SERVICE_TOKEN']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    validator=FrozenSqlBenchmark(settings['expected'])
    class AzureStages(Stages):
        def stage(self,name,tasks,limit):
            if settings.get('profile_name') or settings.get('blob_accounting'):
                tasks=[dict(t,**({'profile':settings['profile_name']} if settings.get('profile_name') else {}),
                    blob_accounting=settings.get('blob_accounting',False)) for t in tasks]
            return super().stage(name,tasks,limit)
    adapter=AzureStages(folder,settings,opener,token)
    state={'state':'running','completed':0,'total':len(settings['cases']),'valid':0,'current':None,
        'automatic_retries':False,'warmup':False}
    runs=[];environment={'before':health(opener,settings,token)}
    blobs=BlobServiceClient('https://'+settings['data_account']+'.blob.core.windows.net',credential=ManagedIdentityCredential())
    def verify_inputs():
        for item in settings['input_objects']:
            head=blobs.get_blob_client(settings['input']['bucket']['bucket'],item['key']).get_blob_properties()
            if head.size!=item['bytes'] or str(head.etag)!=item['etag'] or head.metadata.get('sebs_sha256')!=item['sha256']:raise ValueError('Frozen input object changed')
    verify_inputs();state['observation_begin_unix']=time.time()
    def checkpoint():
        save(folder/'status.json',state);save(folder/'runs.json',runs);save(folder/'tasks.json',adapter.tasks);save(folder/'environment.json',environment)
        upload()
    checkpoint()
    try:
        for index,case in enumerate(settings['cases']):
            if case.get('profile'):
                settings['profile_name']=case['profile']['name']
            run_id=settings['run_id']+'-'+str(index);state['current']=dict(case,run_id=run_id)
            adapter.current=run_id;adapter.stages=[]
            record=dict(case,run_id=run_id,valid=False,provisioned_worker_vms=len(settings['nodes']))
            runs.append(record);checkpoint();begin=time.perf_counter()
            if case['mode']=='single':
                outputs=adapter.stage('single',[{'query':case['query']}],1)
                rows=outputs[0]['result']['queries'][case['query']]
            else:rows=parallel_query(case['query'],settings['input']['tables'],case['workers'],settings['stage_prefix']+'/'+run_id,adapter.stage)
            record.update(client_s=time.perf_counter()-begin,stages=adapter.stages,rows=rows)
            error=validator.validate_output({'queries':[case['query']]},{'result':{'queries':{case['query']:rows}}},None)
            if error:raise ValueError('Frozen answer mismatch')
            record['valid']=True;state['completed']+=1;state['valid']+=1;checkpoint()
            print(case['query'],case['mode'],case['workers'],'valid=True',round(record['client_s'],3),flush=True)
        environment['after']=health(opener,settings,token)
        verify_inputs()
        for node in settings['nodes']:
            key=str(node['worker']);delta=environment['after'][key]['benchmark_queries_submitted']-environment['before'][key]['benchmark_queries_submitted']
            if delta!=sum(t['worker']==node['worker'] for t in adapter.tasks):raise ValueError('Worker counters differ from journal')
        state.update(state='complete',current=None)
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__);raise
    finally:
        state['observation_end_unix']=time.time();checkpoint()


if __name__=='__main__':
    report=run(sys.argv[1]);print(json.dumps(report),flush=True)
    raise SystemExit(0 if report['state']=='complete' else 1)

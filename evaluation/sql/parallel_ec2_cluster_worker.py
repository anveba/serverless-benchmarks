"""Cloud-driver HTTP adapter for the native SeBS SQL stage plans; no Lambda calls."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Lock
import time
import urllib.error
import urllib.request


def save(path, value):
    temporary=path.with_suffix(path.suffix+'.tmp')
    temporary.write_text(json.dumps(value,indent=2)+'\n');temporary.replace(path)


def health_valid(health, expected):
    counter=health.get('benchmark_queries_submitted') if isinstance(health,dict) else None
    return (isinstance(health,dict) and health.get('status')=='ready'
            and type(counter) is int and counter>=0 and all(health.get(k)==v for k,v in expected.items()))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None


class Stages:
    def __init__(self,folder,settings,opener,token):
        self.folder,self.settings,self.opener,self.token=Path(folder),settings,opener,token
        self.tasks,self.stages=[],[]
        self.current=None
        self.lock=Lock()

    def stage(self,name,tasks,limit):
        if not tasks or len(tasks)>limit or not 1<=limit<=len(self.settings['nodes']):raise ValueError('Invalid stage concurrency')
        stage_begin=time.perf_counter()
        def execute(index,task):
            node=self.settings['nodes'][index%limit]
            begin=time.perf_counter()
            record={'run_id':self.current,'stage':name,'task':index,'worker':node['worker'],
                    'instance_id':node['instance_id'],'request':task,'failure':True,'outcome':'unknown',
                    'started_s':begin-stage_begin}
            response=None
            try:
                request=urllib.request.Request('http://'+node['ip']+':8081/query',
                    data=json.dumps(task).encode(),headers={'Content-Type':'application/json','Authorization':'Bearer '+self.token})
                with self.opener.open(request,timeout=360) as result:decoded=json.load(result)
                record['outcome']='response'
                if (decoded.get('worker')!=node['worker'] or type(decoded.get('first_request')) is not bool
                        or not isinstance(decoded.get('result'),dict)
                        or not isinstance(decoded['result'].get('result'),dict)):
                    raise ValueError('Malformed worker response')
                response=decoded['result']
                record.update(failure=False,response=response,first_request=decoded['first_request'],
                              app_handler_s=decoded.get('app_handler_s'))
            except urllib.error.HTTPError as error:
                record.update(outcome='response',http_status=error.code,error_type='HTTPError')
            except Exception as error:
                # Raw native/transport errors can contain secrets; preserve types/outcomes only.
                record['error_type']=type(error).__name__
            finally:
                done=time.perf_counter()
                record.update(client_s=done-begin,response_done_s=done-stage_begin)
                with self.lock:
                    record['record_lock_wait_s']=time.perf_counter()-done
                    self.tasks.append(record)
                    journal_begin=time.perf_counter()
                    with (self.folder/'task-journal.jsonl').open('a') as stream:
                        stream.write(json.dumps(record,separators=(',',':'))+'\n')
                    record['checkpoint_s']=time.perf_counter()-journal_begin
            return record,response
        with ThreadPoolExecutor(max_workers=limit) as pool:
            results=list(pool.map(lambda pair:execute(*pair),enumerate(tasks)))
        self.stages.append({'stage':name,'tasks':len(tasks),'physical_workers':limit,
                            'wall_s':time.perf_counter()-stage_begin,
                            'last_response_s':max(r['response_done_s'] for r,_ in results),
                            'checkpoint_s':sum(r['checkpoint_s'] for r,_ in results),
                            'max_record_lock_wait_s':max(r['record_lock_wait_s'] for r,_ in results)})
        if any(r['failure'] for r,_ in results):raise RuntimeError('Stage failed; no query/task retried')
        return [response for _,response in results]


def health(opener,settings,token):
    output={}
    for node in settings['nodes']:
        request=urllib.request.Request('http://'+node['ip']+':8081/health',headers={'Authorization':'Bearer '+token})
        with opener.open(request,timeout=15) as response:current=json.load(response)
        if not health_valid(current,node['health']):raise ValueError('Worker identity/allocation differs')
        output[str(node['worker'])]=current
    return output


def verify_inputs(s3,settings):
    for item in settings['input_objects']:
        head=s3.head_object(Bucket=settings['input']['bucket']['bucket'],Key=item['key'])
        if head['ContentLength']!=item['bytes'] or head['ETag']!=item['etag']:raise ValueError('Input changed')
        if item.get('version_id') and head.get('VersionId')!=item['version_id']:raise ValueError('Input version changed')


def run(folder):
    import boto3
    from plans import parallel_query
    from validation import rows_match
    folder=Path(folder);settings=json.loads((folder/'settings.json').read_text())
    state={'state':'checking','completed':0,'total':len(settings['cases']),'valid':0,'current':None,
           'automatic_retries':False,'warmup':False,'started_at':datetime.now(timezone.utc).isoformat()}
    s3=boto3.client('s3',region_name=settings['region'])
    runs,environment=[],{}
    stages=None
    def checkpoint():
        save(folder/'status.json',state);save(folder/'runs.json',runs);save(folder/'environment.json',environment)
        if stages is not None:save(folder/'tasks.json',stages.tasks)
        for name in ['status.json','runs.json','tasks.json','environment.json','task-journal.jsonl']:
            path=folder/name
            if path.exists():s3.put_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name,Body=path.read_bytes())
    try:
        token=boto3.client('secretsmanager',region_name=settings['region']).get_secret_value(SecretId=settings['secret_id'])['SecretString']
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        environment['before']=health(opener,settings,token)
        verify_inputs(s3,settings)
        state.update(state='running',observation_begin_unix=time.time())
        stages=Stages(folder,settings,opener,token)
        checkpoint()
        for index,case in enumerate(settings['cases']):
            run_id=settings['run_id']+'-'+str(index)
            state['current']={**case,'run_id':run_id}
            stages.current,stages.stages=run_id,[]
            record={**case,'run_id':run_id,'valid':False,'provisioned_worker_vms':len(settings['nodes'])}
            runs.append(record);checkpoint()
            begin=time.perf_counter()
            if case['mode']=='single':
                outputs=stages.stage('single',[{'query':case['query']}],1)
                rows=outputs[0]['result']['queries'][case['query']]
            else:
                rows=parallel_query(case['query'],settings['input']['tables'],case['workers'],
                                    settings['stage_prefix']+'/'+run_id,stages.stage)
            record.update(client_s=time.perf_counter()-begin,stages=stages.stages,rows=rows)
            record['valid']=rows_match(rows,settings['expected'][case['query']])
            if not record['valid']:raise ValueError('Answer mismatch; no query retried')
            state['completed']+=1;state['valid']+=1
            checkpoint()
            print(case['query'],case['mode'],'workers='+str(case['workers']),'valid=True',
                  'client='+format(record['client_s'],'.3f')+'s',flush=True)
        environment['after']=health(opener,settings,token)
        verify_inputs(s3,settings)
        for node in settings['nodes']:
            key=str(node['worker'])
            delta=environment['after'][key]['benchmark_queries_submitted']-environment['before'][key]['benchmark_queries_submitted']
            expected=sum(t['worker']==node['worker'] for t in stages.tasks)
            if delta!=expected:raise ValueError('Worker task counters do not reconcile')
        state.update(state='complete',current=None)
    except BaseException as error:
        if runs and stages is not None:runs[-1].setdefault('stages',stages.stages)
        state.update(state='failed',error_type=type(error).__name__,
                     error='Run stopped; inspect saved task outcomes; no query retried')
    finally:
        state.update(finished_at=datetime.now(timezone.utc).isoformat(),observation_end_unix=time.time())
        checkpoint()
    return state


if __name__=='__main__':
    import sys
    result=run(sys.argv[1]);print(json.dumps(result),flush=True)
    raise SystemExit(0 if result['state']=='complete' else 1)

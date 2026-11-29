"""Cloud-driver measurements of one frozen larger-VM memory batch."""
from datetime import datetime,timezone
import json
from pathlib import Path
import time
import urllib.request
import urllib.error


def save(path,value):
    tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(json.dumps(value,indent=2)+'\n');tmp.replace(path)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None


def run(folder):
    import boto3
    from validation import rows_match
    folder=Path(folder);settings=json.loads((folder/'settings.json').read_text())
    state={'state':'checking','completed':0,'valid':0,'total':len(settings['cases']),
           'automatic_retries':False,'warmup':False,'current':None,'started_at':datetime.now(timezone.utc).isoformat()}
    runs=[];environment={};s3=boto3.client('s3',region_name=settings['region'])
    def checkpoint():
        for name,data in [('status.json',state),('runs.json',runs),('environment.json',environment)]:
            save(folder/name,data)
            s3.put_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name,Body=(folder/name).read_bytes())
    try:
        token=boto3.client('secretsmanager',region_name=settings['region']).get_secret_value(SecretId=settings['secret_id'])['SecretString']
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        def health():
            req=urllib.request.Request('http://'+settings['server_ip']+':8081/health',headers={'Authorization':'Bearer '+token})
            with opener.open(req,timeout=15) as response:data=json.load(response)
            if (data.get('status')!='ready' or type(data.get('benchmark_queries_submitted')) is not int
                    or any(data.get(k)!=v for k,v in settings['health'].items())):
                raise ValueError('Worker identity or active memory allocation differs')
            return data
        environment['before']=health()
        for item in settings['input_objects']:
            head=s3.head_object(Bucket=settings['input']['bucket']['bucket'],Key=item['key'])
            if head['ContentLength']!=item['bytes'] or head['ETag']!=item['etag'] or (item.get('version_id') and head.get('VersionId')!=item['version_id']):
                raise ValueError('Frozen input changed')
        state.update(state='running',observation_begin_unix=time.time());checkpoint()
        for index,case in enumerate(settings['cases']):
            state['current']=case;checkpoint()
            record={**case,'index':index,'failure':True,'valid':False,'outcome':'unknown'}
            request=urllib.request.Request('http://'+settings['server_ip']+':8081/query',
                data=json.dumps({'query':case['query'],'profile':case['profile']['name']}).encode(),
                headers={'Content-Type':'application/json','Authorization':'Bearer '+token})
            begin=time.perf_counter()
            try:
                with opener.open(request,timeout=360) as response:raw=response.read()
                record.update(client_s=time.perf_counter()-begin,outcome='response')
                decoded=json.loads(raw)
                if (decoded.get('profile')!=case['profile'] or decoded.get('query')!=case['query']
                        or type(decoded.get('first_request')) is not bool):raise ValueError('Response identity differs')
                record.update(response=decoded['result'],app_handler_s=decoded['app_handler_s'],
                              first_request=decoded['first_request'],failure=False)
                record['valid']=rows_match(decoded['result']['result']['queries'][case['query']],settings['expected'][case['query']])
            except urllib.error.HTTPError as error:
                record.update(client_s=time.perf_counter()-begin,outcome='response',http_status=error.code,error_type='HTTPError')
            except Exception as error:
                record.update(client_s=record.get('client_s',time.perf_counter()-begin),error_type=type(error).__name__)
            runs.append(record);checkpoint()
            if record['failure'] or not record['valid']:raise RuntimeError('Query failed or invalid; no query retried')
            state.update(completed=index+1,valid=index+1);checkpoint()
            print(case['query'],case['profile']['name'],'valid=True client='+format(record['client_s'],'.3f')+'s',flush=True)
        environment['after']=health()
        if environment['after']['benchmark_queries_submitted']-environment['before']['benchmark_queries_submitted']!=len(runs):
            raise ValueError('Concurrent query activity detected')
        state.update(state='complete',current=None,observation_end_unix=time.time(),finished_at=datetime.now(timezone.utc).isoformat())
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Stopped; raw exception omitted; no query retry')
    finally:checkpoint()
    return state


if __name__=='__main__':
    import sys
    result=run(sys.argv[1]);print(json.dumps(result),flush=True)
    raise SystemExit(0 if result['state']=='complete' else 1)

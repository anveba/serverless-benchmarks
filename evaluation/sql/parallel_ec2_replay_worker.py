"""Serial paired EC2/Lambda baseline worker, run only by explicit start command."""
import base64
import copy
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import platform
import re
import sys
import time
import urllib.error
import urllib.request


def utc():
    return datetime.now(timezone.utc).isoformat()


def save(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def schedule(repetitions):
    if type(repetitions) is not int or not 1 <= repetitions <= 10:
        raise ValueError('Use 1..10 repetitions')
    cases = []
    queries = ['q6','q1','q12']
    for repetition in range(repetitions):
        order = queries[repetition % 3:] + queries[:repetition % 3]
        for index, query in enumerate(order):
            backends = ['ec2','lambda'] if (repetition + index) % 2 == 0 else ['lambda','ec2']
            for backend in backends:
                cases.append({'index':len(cases),'repetition':repetition+1,'query':query,'backend':backend})
    return cases


def rows_match(actual, expected):
    if not isinstance(actual,list) or len(actual) != len(expected):
        return False
    for row, reference in zip(actual, expected):
        if not isinstance(row,list) or len(row) != len(reference):
            return False
        for value, wanted in zip(row,reference):
            if value is None or wanted is None:
                if value is not wanted:return False
                continue
            if isinstance(value,bool) or isinstance(wanted,bool):return False
            try:
                number, target = float(value), float(wanted)
            except (ValueError,TypeError):
                if value != wanted:return False
                continue
            if (not math.isfinite(number) or not math.isfinite(target) or
                    abs(number-target) > max(.01,1e-6*abs(target))):
                return False
    return True


def parse_report(encoded):
    text=base64.b64decode(encoded or '').decode('utf-8',errors='replace')
    lines=[line for line in text.splitlines() if line.startswith('REPORT RequestId:')]
    result={'available':False}
    if not lines:return result
    line=lines[-1]
    patterns={'request_id':r'REPORT RequestId:\s*(\S+)',
              'duration_ms':r'\bDuration:\s*([0-9.]+)\s*ms',
              'billed_ms':r'Billed Duration:\s*(\d+)\s*ms',
              'memory_mib':r'Memory Size:\s*(\d+)\s*MB',
              'init_ms':r'Init Duration:\s*([0-9.]+)\s*ms'}
    for key,pattern in patterns.items():
        match=re.search(pattern,line)
        if match:result[key]=match.group(1) if key=='request_id' else float(match.group(1))
    result['available']=all(k in result for k in ['request_id','billed_ms','memory_mib'])
    if result['available']:
        result['gb_seconds']=result['memory_mib']/1024*result['billed_ms']/1000
    return result


def request(case, config, lam, opener, token):
    query=case['query']
    payload=copy.deepcopy(config['input'])
    payload.update(queries=[query],threads=config['settings']['threads'],
                   memory_limit_mb=config['settings']['duckdb-memory-mb'],profile=config['settings']['profile'])
    body=json.dumps(payload).encode() if case['backend']=='lambda' else json.dumps({'query':query}).encode()
    http_request=urllib.request.Request('http://'+config['server_ip']+':8080/query',data=body,
        headers={'Content-Type':'application/json','Authorization':'Bearer '+token}) if case['backend']=='ec2' else None
    record={**case,'failure':True,'outcome':'unknown','valid':False,'started_at':utc()}
    begin=time.perf_counter()
    try:
        if case['backend']=='lambda':
            response=lam.invoke(FunctionName=config['function'],InvocationType='RequestResponse',
                                LogType='Tail',Payload=body)
            raw=response['Payload'].read()
        else:
            with opener.open(http_request,timeout=360) as response:
                raw=response.read()
        # End the common client timer at the complete response body. Decode/validate later.
        record['client_s']=time.perf_counter()-begin
        record['outcome']='response'
        if case['backend']=='lambda':
            meter=parse_report(response.get('LogResult',''))
            record.update(provider_metrics=meter,request_id=meter.get('request_id'))
            if response.get('FunctionError') or response.get('StatusCode') != 200:
                record['error']='Lambda execution failed; raw error payload omitted to protect secrets'
                return record
            outer=json.loads(raw)
            decoded=outer['body']
            if isinstance(decoded,str):decoded=json.loads(decoded)
            record.update(cold_start=decoded.get('is_cold'),container_id=decoded.get('container_id'),
                          request_id=decoded.get('request_id',record['request_id']))
        else:
            decoded=json.loads(raw)
            record['first_request']=decoded.get('first_request')
            record['app_handler_s']=decoded.get('app_handler_s')
        envelope=decoded['result']
        rows=envelope['result']['queries'][query]
        record.update(failure=False,response=envelope,rows=rows)
    except urllib.error.HTTPError as error:
        record.update(client_s=time.perf_counter()-begin,outcome='response',http_status=error.code,
                      error='EC2 returned an error; no query retried')
    except Exception as error:
        record.setdefault('client_s',time.perf_counter()-begin)
        record.update(error_type=type(error).__name__,error='Request failed; server outcome may be unknown; not retried')
    finally:
        record['completed_at']=utc()
    return record


def health(opener,config,token):
    req=urllib.request.Request('http://'+config['server_ip']+':8080/health',
                              headers={'Authorization':'Bearer '+token})
    with opener.open(req,timeout=15) as response:result=json.load(response)
    if (result.get('status')!='ready' or result.get('package_sha256')!=config['package_sha256'] or
            result.get('input_identity')!=config['input_identity'] or
            result.get('threads')!=config['settings']['threads'] or
            result.get('duckdb_memory_mb')!=config['settings']['duckdb-memory-mb']):
        raise ValueError('Private native service identity differs')
    return result


def verify_inputs(s3,config):
    identities=[]
    for item in config['input_objects']:
        head=s3.head_object(Bucket=config['input']['bucket']['bucket'],Key=item['key'])
        if head['ContentLength']!=item['bytes'] or head['ETag']!=item['etag']:
            raise ValueError('SF10 input object changed')
        if item.get('version_id') and head.get('VersionId')!=item['version_id']:
            raise ValueError('SF10 input version changed')
        identities.append({'key':item['key'],'bytes':head['ContentLength'],'etag':head['ETag']})
    return identities


def run(directory):
    import boto3
    from botocore.config import Config
    directory=Path(directory)
    settings=json.loads((directory/'settings.json').read_text())
    config=json.loads(Path('/opt/sebs-parallel/config.json').read_text())
    if config['package_sha256']!=settings['package_sha256'] or config['input_identity']!=settings['input_identity']:
        raise ValueError('Driver config differs from frozen settings')
    session=boto3.Session(region_name=config['region'])
    options=Config(connect_timeout=10,read_timeout=960,retries={'total_max_attempts':1})
    s3=session.client('s3',config=options)
    lam=session.client('lambda',config=options)
    token=session.client('secretsmanager',config=options).get_secret_value(SecretId=config['secret_id'])['SecretString']
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    state={'state':'checking','completed':0,'total':len(settings['cases']),'valid':0,
           'current':None,'automatic_retries':False,'warmup':False}
    records=[]
    def upload():
        for name in ['status.json','records.json','environment.json']:
            path=directory/name
            if path.exists():s3.put_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name,Body=path.read_bytes())
    try:
        live=lam.get_function_configuration(FunctionName=config['function'])
        if live['CodeSha256']!=config['lambda_code_sha256'] or live['MemorySize']!=config['settings']['memory']:
            raise ValueError('Lambda package/allocation differs')
        before=health(opener,config,token)
        environment={'driver_python':platform.python_version(),'driver_boto3':boto3.__version__,
                     'server_before':before,'input_before':verify_inputs(s3,config),
                     'client_timer':'request until complete body; JSON parsing and validation excluded',
                     'lambda':{k:live.get(k) for k in ['FunctionName','CodeSha256','Runtime','MemorySize','Timeout','Architectures']}}
        save(directory/'environment.json',environment)
        state.update(state='running',started_at=utc(),observation_begin_unix=time.time())
        save(directory/'records.json',records)
        save(directory/'status.json',state);upload()
        for case in settings['cases']:
            state['current']=case
            save(directory/'status.json',state)
            record=request(case,config,lam,opener,token)
            record['valid']=(not record['failure'] and rows_match(record.get('rows'),settings['expected'][case['query']]))
            records.append(record)
            state['completed']+=1;state['valid']+=int(record['valid'])
            save(directory/'records.json',records)
            save(directory/'status.json',state);upload()
            print(f"{state['completed']}/{state['total']} {case['backend']} {case['query']} "
                  f"valid={record['valid']} client={record['client_s']:.3f}s",flush=True)
            if not record['valid']:
                raise RuntimeError('Execution failed or answer invalid; inspect records; no query retried')
        environment.update(server_after=health(opener,config,token),input_after=verify_inputs(s3,config))
        if environment['server_after']['benchmark_queries_submitted']-before['benchmark_queries_submitted'] != sum(c['backend']=='ec2' for c in settings['cases']):
            raise ValueError('Server query counter changed unexpectedly')
        after=lam.get_function_configuration(FunctionName=config['function'])
        if after['CodeSha256']!=live['CodeSha256'] or after['MemorySize']!=live['MemorySize']:
            raise ValueError('Lambda changed during comparison')
        save(directory/'environment.json',environment)
        state.update(state='complete',current=None)
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error=str(error))
        raise
    finally:
        state.update(finished_at=utc(),observation_end_unix=time.time())
        save(directory/'status.json',state)
        save(directory/'records.json',records)
        upload()


if __name__=='__main__':
    run(sys.argv[1])

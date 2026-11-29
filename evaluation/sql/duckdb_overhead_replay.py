"""Serial, counterbalanced EC2/Lambda diagnostic requests; no automatic query retries."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import random
import re
from statistics import mean
import time
import urllib.error
import urllib.request

QUERIES = ('q6', 'q1', 'q12', 'q3', 'q21')
CONTROLS = ('cpu_scan','cpu_group','minimal')
OPERATOR_QUERIES = ('cpu_scan','cpu_group','q1','q21')
REMAINING_OPERATOR_QUERIES=('q6','q3','q12')
EXPRESSION_CASES=('expr_mod32','expr_mask31','expr_mod97','expr_mul97')
NATIVE_CASES=('native_arithmetic','native_division','native_chase_32k','native_chase_1m','native_chase_64m')
STAGES = ('import_s', 'open_s', 'extension_s', 'credentials_s', 'setup_s',
          'instrumentation_setup_s', 'sql_fetch_s', 'instrumentation_collect_s',
          'result_conversion_and_json_s', 'close_s', 'handler_s')
RUN_ID = re.compile('[a-z][a-z0-9-]{0,39}')


def utc(): return datetime.now(timezone.utc).isoformat()


def read(path): return json.loads(path.read_text())


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n'); temporary.replace(path)


def schedule(repetitions, seed=710, study='profiles'):
    if type(repetitions) is not int or not 1 <= repetitions <= 30:
        raise ValueError('Use 1..30 retained cycles')
    rng = random.Random(seed); cases = []
    if study not in ('profiles','local-vs-s3','threads','controls','operators','native','expressions','operators-remaining','scan-paths'): raise ValueError('Unknown study design')
    cells = ([('ec2',False,'s3'),('lambda',False,'s3'),('ec2',True,'s3'),('lambda',True,'s3')]
             if study=='profiles' else [('ec2',False,'s3'),('lambda',False,'s3'),('ec2',False,'local'),('lambda',False,'local')])
    if study=='threads':cells=[('ec2',False,'local',1),('lambda',False,'local',1),('ec2',False,'local',2),('lambda',False,'local',2)]
    if study=='scan-paths':
        for cycle in range(repetitions+1):
            queries=list(REMAINING_OPERATOR_QUERIES);rng.shuffle(queries)
            cells=[(b,m,p) for b in ('ec2','lambda') for m in ('local','materialized') for p in (False,True)]
            for number,query in enumerate(queries):
                shift=(cycle+number)%8;order=cells[shift:]+cells[:shift]
                if cycle%2:order.reverse()
                for backend,mode,profile in order:
                    cases.append({'index':len(cases),'cycle':cycle,'warmup':cycle==0,'query':query,
                        'backend':backend,'threads':1,'profile':profile,'mode':mode,'operator_profile':profile})
        return cases
    if study=='expressions':
        for cycle in range(repetitions+1):
            queries=list(EXPRESSION_CASES);rng.shuffle(queries)
            cells=[(b,p) for b in ('ec2','lambda') for p in (False,True)]
            for number,query in enumerate(queries):
                shift=(cycle+number)%4;order=cells[shift:]+cells[:shift]
                if cycle%2:order.reverse()
                for backend,profile in order:
                    cases.append({'index':len(cases),'cycle':cycle,'warmup':cycle==0,'query':query,
                        'backend':backend,'threads':1,'profile':profile,'mode':'memory','operator_profile':profile})
        return cases
    if study=='native':
        for cycle in range(repetitions+1):
            queries=list(NATIVE_CASES);rng.shuffle(queries)
            for number,query in enumerate(queries):
                backends=('ec2','lambda') if (cycle+number)%2==0 else ('lambda','ec2')
                for backend in backends:
                    cases.append({'index':len(cases),'cycle':cycle,'warmup':cycle==0,'query':query,
                                  'backend':backend,'threads':1,'profile':False,'mode':'native'})
        return cases
    if study in ('operators','operators-remaining'):
        operator_queries=REMAINING_OPERATOR_QUERIES if study=='operators-remaining' else OPERATOR_QUERIES
        for cycle in range(repetitions+1):
            queries=list(operator_queries);rng.shuffle(queries)
            cells=[(b,t,p) for b in ('ec2','lambda') for t in (1,2) for p in (False,True)]
            for number,query in enumerate(queries):
                shift=(cycle+number)%len(cells);order=cells[shift:]+cells[:shift]
                if cycle%2:order.reverse()
                for backend,threads,profile in order:
                    cases.append({'index':len(cases),'cycle':cycle,'warmup':cycle==0,'query':query,
                        'backend':backend,'threads':threads,'profile':profile,
                        'mode':'memory' if query in CONTROLS else 'local','operator_profile':profile})
        return cases
    if study=='controls':
        for cycle in range(repetitions+1):
            controls=list(CONTROLS);rng.shuffle(controls)
            for query in controls:
                cells=[(b,t) for b in ('ec2','lambda') for t in ((1,) if query=='minimal' else (1,2))]
                shift=cycle%len(cells);cells=cells[shift:]+cells[:shift]
                if cycle%2:cells.reverse()
                for backend,threads in cells:
                    cases.append({'index':len(cases),'cycle':cycle,'warmup':cycle==0,'query':query,
                                  'backend':backend,'threads':threads,'profile':False,'mode':'memory'})
        return cases
    for cycle in range(repetitions + 1):
        queries = list(QUERIES); rng.shuffle(queries)
        for number, query in enumerate(queries):
            shift = (cycle + number) % 4
            order = cells[shift:] + cells[:shift]
            if cycle % 2: order = list(reversed(order))
            for cell in order:
                backend, profile, mode = cell[:3]
                cases.append({'index': len(cases), 'cycle': cycle, 'warmup': cycle == 0,
                              'query': query, 'backend': backend, 'profile': profile, 'mode': mode})
                if study=='threads':cases[-1]['threads']=cell[3]
    return cases


def official_answers():
    import duckdb
    if duckdb.__version__ != '2.0.0': raise ValueError('Host reference requires DuckDB 2.0.0')
    with duckdb.connect(config={'autoinstall_known_extensions': False}) as con:
        installed = con.execute("SELECT installed FROM duckdb_extensions() WHERE extension_name='tpch'").fetchone()
        if not installed or not installed[0]: con.execute("INSTALL tpch FROM 'https://extensions.duckdb.org'")
        con.execute('LOAD tpch')
        result = {}
        for query in QUERIES:
            row = con.execute('SELECT answer FROM tpch_answers() WHERE scale_factor=1 AND query_nr=?',
                              [int(query[1:])]).fetchone()
            if row is None: raise ValueError('Missing official reference for ' + query)
            result[query] = list(csv.reader(io.StringIO(row[0]), delimiter='|'))[1:]
    return result


def control_answers():
    # Independent integer arithmetic, not DuckDB executing its own reference.
    period=97*89;count=20000000
    cycle=sum((i%97)*(i%89) for i in range(period))
    scan=(count//period)*cycle+sum((i%97)*(i%89) for i in range(count%period))
    grouped=[]
    for bucket in range(32):
        n=(10000000-1-bucket)//32+1
        total=(n//997)*(997*996//2)+sum((bucket+32*i)%997 for i in range(n%997))
        grouped.append([bucket,n,total])
    return {'cpu_scan':[[scan]],'cpu_group':grouped,'minimal':[[1]]}


def expression_answers():
    n=20000000;scale=1<<40;multiplier=11335171421;excess=97*multiplier-scale
    # For 0 <= i < n, quotient rounding error < 1/97. Intermediate products fit BIGINT.
    if not (0<=excess<97 and n*excess<scale and n*multiplier<(1<<63)):
        raise ValueError('Reciprocal rewrite is not proven for the fixed input range')
    def total(modulus):
        cycles,remainder=divmod(n,modulus)
        return cycles*modulus*(modulus-1)//2+remainder*(remainder-1)//2
    return {name:[[total(32 if name in ('expr_mod32','expr_mask31') else 97)]] for name in EXPRESSION_CASES}


def valid_result(body, case, expected):
    if case.get('mode')=='native':return valid_native(body,case,expected)
    if body.get('query') != case['query']: return False
    config = body.get('configuration', {})
    expected_config = {'duckdb': '2.0.0', 'threads': case.get('threads',2), 'memory_limit': '1536MB', 'profile': case['profile'],
                  'mode': case['mode'], 'fresh_connection': True, 'external_file_cache': False}
    if case['query']=='minimal':expected_config.update(duckdb=None,memory_limit=None,fresh_connection=False)
    if config != expected_config:return False
    if type(body.get('environment', {}).get('first_request')) is not bool: return False
    if case['mode'] in ('local','materialized') and type(body.get('preparation',{}).get('cache_hit')) is not bool: return False
    for values in (body.get('measurement', {}), body.get('wrapper', {})):
        if not values or any(not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0 for v in values.values()):
            return False
    if case.get('operator_profile'):
        profile=(body.get('io') or {}).get('operator_profile')
        if not isinstance(profile,dict):return False
        try:profile_operators(profile)
        except (ValueError,TypeError,KeyError):return False
    if not all(k in body['measurement'] for k in STAGES): return False
    if 'threads' in case and case['query']!='minimal' and not all(k in body['measurement'] for k in ('sql_user_cpu_s','sql_system_cpu_s')):return False
    if not all(k in body['wrapper'] for k in ('user_cpu_s', 'system_cpu_s')): return False
    if not isinstance(body.get('app_handler_s'), (int, float)) or not math.isfinite(body['app_handler_s']) or body['app_handler_s'] < 0:
        return False
    rows = body.get('result', {}).get('queries', {}).get(case['query'])
    if not isinstance(rows, list) or len(rows) != len(expected): return False
    if case['query'] in CONTROLS or case['query'] in EXPRESSION_CASES:
        return rows==expected and all(type(v) is int for row in rows for v in row)
    for actual, reference in zip(rows, expected):
        if not isinstance(actual, list) or len(actual) != len(reference): return False
        for value, target in zip(actual, reference):
            try:
                a, b = float(value), float(target)
            except (ValueError, TypeError):
                if str(value) != str(target): return False
            else:
                if not math.isfinite(a) or abs(a-b) > max(.01, 1e-6 * abs(b)): return False
    return True


def native_report(text):
    result = {}
    for field, pattern in [('execution_ms', r'(?<!Billed )Duration: ([\d.]+) ms'),
                           ('billed_ms', r'Billed Duration: ([\d.]+) ms'),
                           ('initialization_ms', r'Init Duration: ([\d.]+) ms')]:
        match = re.search(pattern, text)
        result[field] = float(match[1]) if match else None
    return result


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs): return None


def request(case, lam, opener, config, token):
    import base64
    event = {k: case[k] for k in ('query', 'profile', 'mode')}
    if 'threads' in case:event['threads']=case['threads']
    payload = json.dumps(event).encode()
    begin = time.perf_counter()
    native = None
    try:
        if case['backend'] == 'lambda':
            response = lam.invoke(FunctionName=config['function_name'], InvocationType='RequestResponse',
                                  LogType='Tail', Payload=payload)
            headers_done = time.perf_counter()
            data = response['Payload'].read()
            finish = time.perf_counter()
            logs = base64.b64decode(response.get('LogResult', '')).decode()
            native = {'response_metadata': response.get('ResponseMetadata'), 'report_text': logs,
                      'function_error': response.get('FunctionError'), 'parsed': native_report(logs)}
            if response.get('FunctionError'):
                native['function_error_payload'] = json.loads(data)
                raise RuntimeError('Lambda returned a function error')
            serialization = None
        else:
            req = urllib.request.Request(config['server_endpoint'] + '/query', data=payload,
                headers={'Content-Type': 'application/json', 'Authorization': 'Bearer ' + token})
            with opener.open(req, timeout=180) as response:
                headers_done = time.perf_counter()
                data = response.read(); finish = time.perf_counter()
                serialization = response.headers.get('X-SeBS-Serialization-Seconds')
        parse_started=time.perf_counter();body = json.loads(data)
        parse_s=time.perf_counter()-parse_started
        return {'client_s': finish-begin, 'response_bytes': len(data), 'response': body,
                'native_lambda': native, 'http_serialization_s': float(serialization) if serialization else None,
                'response_headers_s':headers_done-begin,'response_read_s':finish-headers_done,
                'response_decode_s':parse_s,
                'failure': False}
    except Exception as error:
        return {'client_s': time.perf_counter()-begin, 'failure': True, 'error_type': type(error).__name__,
                'outcome': 'unknown_or_failed; no automatic retry', 'native_lambda': native}


def remote(job):
    import boto3
    from botocore.config import Config
    job = Path(job)
    if (job/'status.json').exists(): raise ValueError('Run already started; never replay it')
    settings = read(job/'settings.json'); config = read(Path('/opt/sebs-overhead/config.json'))
    s3 = boto3.client('s3', region_name=config['region'])
    lam = boto3.client('lambda', region_name=config['region'], config=Config(
        retries={'total_max_attempts': 1}, read_timeout=180, connect_timeout=10))
    opener = urllib.request.build_opener(NoRedirect())
    def upload():
        # Publish completion after the corresponding records, not before them.
        for name in ('settings.json', 'runtime.json', 'preload.json', 'records.jsonl', 'status.json'):
            path = job/name
            if path.exists(): s3.upload_file(str(path), config['bucket'], settings['report_prefix']+name)
    state = {'state': 'running', 'completed': 0, 'total': len(settings['cases']), 'valid': 0,
             'started_at': utc(), 'current': None, 'automatic_retries': False}
    save(job/'status.json', state)
    try:
        import duckdb_overhead_runtime as runtime
        local = runtime.runtime()
        if local['source_sha256'] != settings['sources'] or local['manifest_sha256'] != settings['manifest_sha256']:
            raise ValueError('Driver package/input snapshot changed')
        if settings.get('adapter_sha256') and local.get('adapter_sha256')!=settings['adapter_sha256']:
            raise ValueError('Driver adapter revision differs')
        configuration = lam.get_function_configuration(FunctionName=config['function_name'])
        if (configuration['CodeSha256'] != settings['function_sha256'] or
                configuration['MemorySize'] != settings.get('lambda_memory_mib', 2048)):
            raise ValueError('Lambda package/allocation changed since submission')
        token = boto3.client('secretsmanager', region_name=config['region']).get_secret_value(
            SecretId=config['secret_id'])['SecretString']
        req = urllib.request.Request(config['server_endpoint']+'/health', headers={'Authorization':'Bearer '+token})
        with opener.open(req, timeout=15) as response: health=json.load(response)
        if health['runtime']['source_sha256'] != settings['sources'] or health['runtime']['manifest_sha256'] != settings['manifest_sha256']:
            raise ValueError('Service package/input snapshot changed')
        if settings.get('adapter_sha256') and health['runtime'].get('adapter_sha256')!=settings['adapter_sha256']:
            raise ValueError('Service adapter revision differs')
        save(job/'runtime.json', {'driver': local, 'service': health,
            'lambda_configuration': {k: configuration.get(k) for k in ('MemorySize','Runtime','Architectures','CodeSha256')},
            'timing': 'perf_counter around request and full response read; validation/persistence excluded'})
        if settings.get('study')=='native':
            expected_native=settings['cases'][0]['native_files']
            if local.get('native_files')!=expected_native or health['runtime'].get('native_files')!=expected_native:
                raise ValueError('Driver/service native files differ from recorded artifact')
        upload()
        if settings.get('study') in ('local-vs-s3','threads','operators','operators-remaining','scan-paths'):
            initial={}
            for backend in ('ec2','lambda'):
                payload=json.dumps({'query':'preload'}).encode()
                if backend=='lambda':
                    response=lam.invoke(FunctionName=config['function_name'],InvocationType='RequestResponse',Payload=payload)
                    prepared=json.load(response['Payload'])
                    if response.get('FunctionError'):raise RuntimeError('Lambda preload failed; no query submitted')
                else:
                    req=urllib.request.Request(config['server_endpoint']+'/query',data=payload,
                        headers={'Content-Type':'application/json','Authorization':'Bearer '+token})
                    with opener.open(req,timeout=180) as response:prepared=json.load(response)
                if prepared.get('query')!='preload' or not prepared.get('result',{}).get('ok'):
                    raise RuntimeError('Cache preparation failed; no query submitted')
                initial[backend]=prepared
            save(job/'preload.json',initial);upload()
        for case in settings['cases']:
            state['current'] = case; save(job/'status.json', state)
            stamp = utc(); result = request(case, lam, opener, config, token)
            result.update(case, started_at=stamp, completed_at=utc())
            result['valid'] = (not result['failure'] and valid_result(result['response'], case, settings['expected'][case['query']]))
            with (job/'records.jsonl').open('a') as stream: stream.write(json.dumps(result)+'\n')
            state['completed'] += 1; state['valid'] += int(result['valid'])
            save(job/'status.json', state)
            print(f"{state['completed']}/{state['total']} {case['backend']} {case['query']} profile={case['profile']} warmup={case['warmup']} valid={result['valid']} client={result['client_s']:.3f}s", flush=True)
            if state['completed'] % 10 == 0: upload()
            if not result['valid']: raise RuntimeError('Request failed or answer invalid; inspect saved record; no query retried')
        state.update(state='complete', current=None, finished_at=utc())
    except BaseException as error:
        state.update(state='failed', error_type=type(error).__name__, error=str(error), finished_at=utc())
        raise
    finally:
        save(job/'status.json', state)
        try: upload()
        except Exception as error: print('Upload failed:', type(error).__name__, '; local records preserved', flush=True)


LAUNCH = r'''
import fcntl,hashlib,json,subprocess
from pathlib import Path
import boto3
request=__REQUEST__
root=Path('/opt/sebs-overhead');cfg=json.loads((root/'config.json').read_text());jobs=root/'jobs';jobs.mkdir(exist_ok=True)
with (jobs/'.submit-lock').open('a') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    active=jobs/'active.json'
    if active.exists():
        previous=json.loads(active.read_text());path=jobs/previous['run_id']/'status.json'
        if not path.exists() or json.loads(path.read_text()).get('state')!='complete':
            raise RuntimeError('Another job is active or unresolved; no new SQL submitted')
    job=jobs/request['run_id']
    if job.exists(): raise RuntimeError('Job directory exists; inspect it, never replay')
    job.mkdir()
    s3=boto3.client('s3',region_name=cfg['region'])
    for name in ('settings.json','runner.py'):
        item=request[name];path=job/name
        s3.download_file(cfg['bucket'],item['key'],str(path))
        assert hashlib.sha256(path.read_bytes()).hexdigest()==item['sha256'],'Runner/settings hash mismatch'
    active.write_text(json.dumps({'run_id':request['run_id']}))
    command=['systemd-run','--unit=sebs-duckdb-'+request['run_id'],'--collect',
        '--property=StandardOutput=append:'+str(job/'run.log'),
        '--property=StandardError=append:'+str(job/'run.log'),
        'docker','run','--rm','--network','host','--platform','linux/amd64',
        '--entrypoint','/var/lang/bin/python','-e','PYTHONPATH=/var/task','-e','AWS_DEFAULT_REGION='+cfg['region'],
        '--mount','type=bind,src=/opt/sebs-overhead/package,dst=/var/task,readonly',
        '--mount','type=bind,src=/opt/sebs-overhead/config.json,dst=/opt/sebs-overhead/config.json,readonly',
        '--mount','type=bind,src='+str(job)+',dst='+str(job),'-w','/var/task',cfg['image'],
        str(job/'runner.py'),'remote','--state-dir',str(job)]
    subprocess.run(command,check=True)
print('Diagnostic study submitted once; use status, then collect. No automatic query retries.')
'''


def host(folder):
    from .duckdb_overhead_aws import context, stack_info
    plan, cf, s3 = context(folder); stack=stack_info(cf, plan)
    if stack is None or stack['StackStatus']!='UPDATE_COMPLETE': raise ValueError('Diagnostic stack is not ready')
    return plan,s3,{x['OutputKey']:x['OutputValue'] for x in stack['Outputs']}


def ssm_command(folder, plan, instance, program, label):
    import boto3
    ssm=boto3.client('ssm',region_name=plan['region'])
    script="/opt/sebs-overhead/control/bin/python - <<'DIAGNOSTIC_CONTROL'\n"+program+'\nDIAGNOSTIC_CONTROL\n'
    response=ssm.send_command(InstanceIds=[instance],DocumentName='AWS-RunShellScript',
        Parameters={'commands':[script],'executionTimeout':['120']},TimeoutSeconds=120)
    command=response['Command']['CommandId'];print('Command ID:',command,flush=True)
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    save(folder/'commands'/(label+'-'+stamp+'.json'),{'command_id':command})
    deadline=time.monotonic()+150
    while time.monotonic()<deadline:
        try:result=ssm.get_command_invocation(CommandId=command,InstanceId=instance)
        except ssm.exceptions.InvocationDoesNotExist:time.sleep(2);continue
        if result['Status'] not in ('Pending','InProgress','Delayed'):
            print('Submission/control status:',result['Status'])
            print(result.get('StandardOutputContent',''),result.get('StandardErrorContent',''))
            save(folder/'commands'/(label+'-'+stamp+'-result.json'),result)
            if result['Status']!='Success':raise RuntimeError('Control command failed; inspect saved output; no automatic resubmission')
            return
        time.sleep(2)
    raise RuntimeError('Control command outcome unresolved; inspect saved command ID, do not resubmit start')


def start(folder, run_id, repetitions, memory_mib=2048, study='profiles'):
    import boto3
    plan,s3,outputs=host(folder)
    local=folder/'runs'/run_id
    if local.exists():raise ValueError('Run already recorded; use status/collect, never replay')
    ready=read(folder/'readiness/latest.json')
    if not ready['all_ready']:raise ValueError('Application readiness did not pass')
    built=read(folder/'build/build-status.json');artifact=read(folder/'deployment-artifact.json')
    if study=='scan-paths' and not artifact.get('scan_paths'):
        raise ValueError('Install the materialized scan-path revision first')
    if study=='expressions' and not artifact.get('expressions'):
        raise ValueError('Install the equivalent-expression revision first')
    if study=='native' and not artifact.get('native_calibration'):
        raise ValueError('Install the verified native calibration library first')
    if study in ('operators','operators-remaining') and not artifact.get('operators'):
        raise ValueError('Install the operator-profile revision and pass readiness first')
    if study=='controls' and not artifact.get('controls'):
        raise ValueError('Install the controls revision and pass readiness first')
    if study=='threads' and not artifact.get('thread_control'):
        raise ValueError('Install the thread-control revision and pass readiness first')
    live=boto3.client('lambda',region_name=plan['region']).get_function_configuration(FunctionName=plan['function_name'])
    function_sha256=__import__('base64').b64encode(bytes.fromhex(artifact['sha256'])).decode()
    if (live['MemorySize']!=memory_mib or live['State']!='Active' or live['LastUpdateStatus']!='Successful'
            or live['CodeSha256']!=function_sha256):
        raise ValueError('Live Lambda allocation/state differs from the requested treatment')
    settings={'run_id':run_id,'cases':schedule(repetitions,study=study),'study':study,'expected':(expression_answers() if study=='expressions' else native_answers(artifact) if study=='native' else control_answers() if study=='controls' else {**official_answers(),**control_answers()} if study=='operators' else official_answers()),
        'sources':artifact.get('sources',built['sources']),'manifest_sha256':built['manifest_sha256'],
        'function_sha256':function_sha256,
        'report_prefix':'reports/diagnostic/'+run_id+'/', 'repetitions':repetitions,'lambda_memory_mib':memory_mib,
        'adapter_sha256':artifact['adapter_sha256'],
        'methodology':'Serial; one excluded initial cycle per cell, rotating/reversed path/profile order; raw cold/warm flags retained; no retries'}
    if study=='native':
        for case in settings['cases']:case['library_sha256']=artifact['native_calibration']['library_sha256'];case['native_files']=artifact['native_calibration']['files']
    source=Path(__file__).read_bytes();encoded=json.dumps(settings,indent=2).encode()
    prefix='artifacts/studies/'+run_id+'/'
    request_data={'run_id':run_id}
    for name,data in [('settings.json',encoded),('runner.py',source)]:
        sha=hashlib.sha256(data).hexdigest();key=prefix+sha+'-'+name
        s3.put_object(Bucket=plan['bucket'],Key=key,Body=data)
        request_data[name]={'key':key,'sha256':sha}
    save(local/'settings.json',settings)
    save(local/'submission.json',{'recorded_before_send':True,'request':request_data})
    ssm_command(folder,plan,outputs['DriverId'],LAUNCH.replace('__REQUEST__',repr(request_data)),'submit-'+run_id)
    print('Planned requests:',len(settings['cases']),'; retained:',sum(not c['warmup'] for c in settings['cases']),
          '; initial excluded:',sum(c['warmup'] for c in settings['cases']))


def status(folder, run_id):
    plan,s3,outputs=host(folder)
    program="""from pathlib import Path
root=Path('/opt/sebs-overhead/jobs')/__RUN_ID__
state=root/'status.json'
print(state.read_text() if state.exists() else 'No status file yet; inspect submission and driver journal')
log=root/'run.log'
if log.exists():print('\\n'.join(log.read_text(errors='replace').splitlines()[-12:]))
""".replace('__RUN_ID__',repr(run_id))
    ssm_command(folder,plan,outputs['DriverId'],program,'status-'+run_id)


def collect(folder, run_id):
    plan,s3,outputs=host(folder);settings=read(folder/'runs'/run_id/'settings.json')
    prefix=settings['report_prefix'];destination=folder/'runs'/run_id/'collected';count=0
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=plan['bucket'],Prefix=prefix):
        for item in page.get('Contents',[]):
            name=item['Key'][len(prefix):]
            if name not in ('settings.json','runtime.json','preload.json','records.jsonl','status.json'):raise ValueError('Unexpected report object')
            destination.mkdir(parents=True,exist_ok=True)
            s3.download_file(plan['bucket'],item['Key'],str(destination/name));count+=1
    print('Collected',count,'files to',destination,'; no queries submitted.')


def summarize(folder, run_id):
    root=folder/'runs'/run_id/'collected';state=read(root/'status.json');settings=read(root/'settings.json')
    records=[json.loads(line) for line in (root/'records.jsonl').read_text().splitlines()]
    if settings.get('study')=='scan-paths':return summarize_scan_paths(folder,run_id,state,settings,records)
    if settings.get('study')=='native':return summarize_native(folder,run_id,state,settings,records)
    if settings.get('study') in ('operators','expressions','operators-remaining'):return summarize_operators(folder,run_id,state,settings,records)
    if settings.get('study')=='controls':return summarize_controls(folder,run_id,state,settings,records)
    if state['state']!='complete' or len(records)!=len(settings['cases']) or not all(r['valid'] for r in records):
        raise ValueError('Study incomplete/invalid; inspect records, never report it as successful')
    results={}
    print('Mean milliseconds. other = client minus application handler; includes wrapper/platform/transport, NOT isolated network.')
    print('path mode profile threads query warm cold cache-miss client SQL CPU credentials setup profiling other SQL-CPU')
    for backend in ('ec2','lambda'):
        for profile,mode,threads in sorted({(c['profile'],c['mode'],c.get('threads',2)) for c in settings['cases']}):
            for query in QUERIES:
                selected=[r for r in records if not r['warmup'] and r['backend']==backend and r['profile']==profile and r['mode']==mode and r.get('threads',2)==threads and r['query']==query]
                warm=[r for r in selected if not r['response']['environment']['first_request'] and (
                    (r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)<=0
                    and (mode!='local' or r['response'].get('preparation',{}).get('cache_hit') is True)]
                entry={'warm_samples':len(warm),'cold_or_initial_samples':sum(
                    r['response']['environment']['first_request'] or ((r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)>0
                    for r in selected),'cache_miss_samples':sum(mode=='local' and not r['response'].get('preparation',{}).get('cache_hit') for r in selected)}
                if warm:
                    entry.update(client_ms=mean(r['client_s'] for r in warm)*1000,
                        sql_ms=mean(r['response']['measurement']['sql_fetch_s'] for r in warm)*1000,
                        cpu_ms=mean(sum(r['response']['wrapper'][k] for k in ('user_cpu_s','system_cpu_s')) for r in warm)*1000,
                        credentials_ms=mean(r['response']['measurement']['credentials_s'] for r in warm)*1000,
                        setup_ms=mean(r['response']['measurement']['setup_s'] for r in warm)*1000,
                        profiling_ms=mean(sum(r['response']['measurement'][k] for k in ('instrumentation_setup_s','instrumentation_collect_s')) for r in warm)*1000,
                        other_ms=mean(r['client_s']-r['response']['app_handler_s'] for r in warm)*1000)
                    entry['stages_ms']={k:mean(r['response']['measurement'][k] for r in warm)*1000
                        for k in warm[0]['response']['measurement']}
                    if all('sql_user_cpu_s' in r['response']['measurement'] for r in warm):
                        entry['sql_cpu_ms']=mean(sum(r['response']['measurement'][k] for k in ('sql_user_cpu_s','sql_system_cpu_s')) for r in warm)*1000
                        entry['sql_cpu_per_wall']=entry['sql_cpu_ms']/entry['sql_ms'] if entry['sql_ms']>0 else None
                key=(f'{backend}/profile-{profile}/{query}' if settings.get('study','profiles')=='profiles' else
                     f'{backend}/threads-{threads}/{query}' if settings.get('study')=='threads' else f'{backend}/mode-{mode}/{query}')
                results[key]=entry
                print(backend,mode,profile,threads,query,entry['warm_samples'],entry['cold_or_initial_samples'],entry['cache_miss_samples'],
                      ' '.join(f'{entry[k]:.1f}' if k in entry else 'unknown' for k in
                               ('client_ms','sql_ms','cpu_ms','credentials_ms','setup_ms','profiling_ms','other_ms','sql_cpu_ms')))
    scaling={}
    if settings.get('study')=='threads':
        print('THREAD SCALING: query EC2-speedup Lambda-speedup Lambda/EC2-at-1-thread Lambda/EC2-at-2-threads')
        for query in QUERIES:
            values=[results[f'{b}/threads-{t}/{query}'].get('sql_ms') for b,t in (('ec2',1),('ec2',2),('lambda',1),('lambda',2))]
            if all(v is not None and v>0 for v in values):
                e1,e2,l1,l2=values
                scaling[query]={'ec2_speedup':e1/e2,'lambda_speedup':l1/l2,
                                'lambda_over_ec2_one_thread':l1/e1,'lambda_over_ec2_two_threads':l2/e2}
                print(query,' '.join(f'{v:.3f}' for v in scaling[query].values()))
            else:print(query,'unknown; insufficient warm samples')
    save(folder/'runs'/run_id/'summary.json',{'requests':len(records),'validated':sum(r['valid'] for r in records),
        'lambda_memory_mib':settings.get('lambda_memory_mib',2048),
        'study':settings.get('study','profiles'),
        'thread_scaling':scaling,
        'excluded_initial_requests':sum(r['warmup'] for r in records),'cells':results,
        'note':'Descriptive warm means; same source/settings, different platform CPU allocation. Profiling changes are part of the treatment.'})


def summarize_controls(folder,run_id,state,settings,records):
    if state['state']!='complete' or len(records)!=len(settings['cases']) or not all(r['valid'] for r in records):
        raise ValueError('Controls incomplete/invalid; inspect raw records; no retries')
    results={}
    print('Warm means in milliseconds; initial/cold samples excluded. Residual is not isolated network time.')
    print('path query threads warm cold client app wrapper SQL SQL-CPU CPU/wall residual provider')
    for backend in ('ec2','lambda'):
        for query in CONTROLS:
            for threads in ((1,) if query=='minimal' else (1,2)):
                selected=[r for r in records if not r['warmup'] and r['backend']==backend and r['query']==query and r['threads']==threads]
                warm=[r for r in selected if not r['response']['environment']['first_request'] and not (
                    (r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)]
                entry={'warm_samples':len(warm),'cold_samples':len(selected)-len(warm)}
                if warm:
                    entry.update(client_ms=mean(r['client_s'] for r in warm)*1000,
                        app_ms=mean(r['response']['app_handler_s'] for r in warm)*1000,
                        wrapper_ms=mean(r['response']['wrapper']['wall_s'] for r in warm)*1000,
                        sql_ms=mean(r['response']['measurement']['sql_fetch_s'] for r in warm)*1000,
                        residual_ms=mean(r['client_s']-r['response']['app_handler_s'] for r in warm)*1000,
                        client_min_ms=min(r['client_s'] for r in warm)*1000,
                        client_max_ms=max(r['client_s'] for r in warm)*1000,
                        client_p95_ms=sorted(r['client_s'] for r in warm)[math.ceil(.95*len(warm))-1]*1000,
                        response_bytes=mean(r['response_bytes'] for r in warm))
                    if query!='minimal':
                        entry['sql_cpu_ms']=mean(sum(r['response']['measurement'][k] for k in ('sql_user_cpu_s','sql_system_cpu_s')) for r in warm)*1000
                        entry['sql_cpu_per_wall']=entry['sql_cpu_ms']/entry['sql_ms'] if entry['sql_ms']>0 else None
                        entry['stages_ms']={k:mean(r['response']['measurement'][k] for r in warm)*1000 for k in warm[0]['response']['measurement']}
                        entry['sql_resources']={k:mean(r['response']['sql_resources'][k] for r in warm) for k in warm[0]['response']['sql_resources']}
                    for key in ('response_headers_s','response_read_s','response_decode_s'):
                        if all(key in r for r in warm):entry[key.replace('_s','_ms')]=mean(r[key] for r in warm)*1000
                    native=[r['native_lambda']['parsed']['execution_ms'] for r in warm if (r.get('native_lambda') or {}).get('parsed',{}).get('execution_ms') is not None]
                    entry['provider_ms']=mean(native) if native else None
                    serial=[r['http_serialization_s'] for r in warm if r.get('http_serialization_s') is not None]
                    entry['http_serialization_ms']=mean(serial)*1000 if serial else None
                results[f'{backend}/{query}/threads-{threads}']=entry
                fields=('client_ms','app_ms','wrapper_ms','sql_ms','sql_cpu_ms','sql_cpu_per_wall','residual_ms','provider_ms')
                print(backend,query,threads,entry['warm_samples'],entry['cold_samples'],
                      ' '.join(f'{entry[k]:.3f}' if entry.get(k) is not None else 'n/a' for k in fields))
    scaling={}
    for query in ('cpu_scan','cpu_group'):
        cells=[results[f'{b}/{query}/threads-{t}'] for b,t in (('ec2',1),('ec2',2),('lambda',1),('lambda',2))]
        if all(c.get('sql_ms',0)>0 for c in cells):
            e1,e2,l1,l2=[c['sql_ms'] for c in cells]
            scaling[query]={'ec2_speedup':e1/e2,'lambda_speedup':l1/l2,
                            'lambda_over_ec2_one_thread':l1/e1,'lambda_over_ec2_two_threads':l2/e2}
            print('SCALING',query,' '.join(f'{k}={v:.3f}' for k,v in scaling[query].items()))
    save(folder/'runs'/run_id/'summary.json',{'study':'controls','requests':len(records),
        'validated':sum(r['valid'] for r in records),'lambda_memory_mib':settings['lambda_memory_mib'],
        'excluded_initial_requests':sum(r['warmup'] for r in records),'cells':results,'scaling':scaling,
        'scope':'Fixed synthetic SQL without Parquet/S3 and minimal request; process CPU is not assigned CPU quota. Request residual combines wrapper/platform/transport.'})


def profile_operators(profile):
    """DuckDB 2.0 profiles use operator/type/timing, unlike older JSON schemas."""
    flattened=[]
    def visit(node,path):
        name=node.get('type',node.get('operator_name',node.get('name')))
        if not name:raise ValueError('Profile operator lacks its type')
        timing=node.get('timing',node.get('operator_timing'))
        if not isinstance(timing,(float,int)) or not math.isfinite(timing) or timing<0:
            raise ValueError('Invalid operator timing')
        flattened.append({'path':path,'type':name,'timing_s':timing,
            'rows':node.get('intermediate_rows',node.get('operator_cardinality')),
            'extra_info':node.get('extra_info',{})})
        for index,child in enumerate(node.get('children',[])):visit(child,path+'/'+str(index))
    roots=profile.get('operator',profile.get('children'))
    if not isinstance(roots,list) or not roots:raise ValueError('No operator tree in saved profile')
    for index,node in enumerate(roots):visit(node,str(index))
    return flattened


def profile_signature(profile):
    plan=[{k:node[k] for k in ('path','type','extra_info')} for node in profile_operators(profile)]
    return hashlib.sha256(json.dumps(plan,sort_keys=True).encode()).hexdigest()


def summarize_operators(folder,run_id,state,settings,records):
    if state['state']!='complete' or len(records)!=len(settings['cases']) or not all(r['valid'] for r in records):
        raise ValueError('Operator study incomplete/invalid; inspect raw records; no retries')
    results={};comparisons={};report=[]
    expression_study=settings.get('study')=='expressions'
    queries=(EXPRESSION_CASES if expression_study else REMAINING_OPERATOR_QUERIES
             if settings.get('study')=='operators-remaining' else OPERATOR_QUERIES)
    thread_counts=(1,) if expression_study else (1,2)
    report.append('Operator timing is an aggregate DuckDB timer; it is not OS CPU time or additive wall time. Profiling changes execution.\n')
    print('Warm means, ms. Profile-on samples are diagnostic; use profile-off for baseline latency.')
    print('path query threads profile warm excluded SQL SQL-CPU CPU/wall profiler-work throttled-ms')
    for backend in ('ec2','lambda'):
        for query in queries:
            for threads in thread_counts:
                for enabled in (False,True):
                    selected=[r for r in records if not r['warmup'] and r['backend']==backend and r['query']==query
                              and r['threads']==threads and r['profile']==enabled]
                    warm=[r for r in selected if not r['response']['environment']['first_request'] and not (
                        (r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)
                        and (r['mode']!='local' or r['response'].get('preparation',{}).get('cache_hit') is True)]
                    entry={'warm_samples':len(warm),'excluded_samples':len(selected)-len(warm)}
                    if warm:
                        entry.update(sql_ms=mean(r['response']['measurement']['sql_fetch_s'] for r in warm)*1000,
                            sql_cpu_ms=mean(sum(r['response']['measurement'][k] for k in ('sql_user_cpu_s','sql_system_cpu_s')) for r in warm)*1000,
                            profiler_work_ms=mean(sum(r['response']['measurement'][k] for k in ('instrumentation_setup_s','instrumentation_collect_s')) for r in warm)*1000)
                        entry['sql_cpu_per_wall']=entry['sql_cpu_ms']/entry['sql_ms'] if entry['sql_ms']>0 else None
                        deltas=[r['response'].get('sql_cgroup') for r in warm]
                        if all(isinstance(d,dict) and 'throttled_usec' in d for d in deltas):
                            entry['cgroup_throttled_ms']=mean(d['throttled_usec'] for d in deltas)/1000
                            entry['cgroup_nr_throttled']=mean(d.get('nr_throttled',0) for d in deltas)
                        if enabled:
                            profiles=[r['response']['io']['operator_profile'] for r in warm]
                            signatures={profile_signature(p) for p in profiles};entry['plan_signatures']=sorted(signatures)
                            if len(signatures)==1:
                                rows=[profile_operators(p) for p in profiles];operators=[]
                                for index,node in enumerate(rows[0]):
                                    operators.append({**{k:node[k] for k in ('path','type','extra_info')},
                                        'mean_timing_ms':mean(row[index]['timing_s'] for row in rows)*1000,
                                        'mean_rows':mean(row[index]['rows'] for row in rows) if all(isinstance(row[index]['rows'],(int,float)) for row in rows) else None})
                                entry['operators']=operators
                            entry['query_profile_ms']=mean(p.get('query',{}).get('total_time',0) for p in profiles)*1000
                            entry['peak_temp_bytes']=max(p.get('system',{}).get('peak_temp_dir_size',0) for p in profiles)
                    key=f'{backend}/{query}/threads-{threads}/profile-{enabled}';results[key]=entry
                    print(backend,query,threads,enabled,entry['warm_samples'],entry['excluded_samples'],
                          ' '.join(f'{entry[k]:.3f}' if entry.get(k) is not None else 'n/a' for k in
                                   ('sql_ms','sql_cpu_ms','sql_cpu_per_wall','profiler_work_ms','cgroup_throttled_ms')))
                    if enabled:
                        report.append(f'\n{key}\n')
                        report.append('| Operator path | Type | Mean timer ms | Mean rows |\n|---|---|---:|---:|')
                        for node in entry.get('operators',[]):
                            report.append(f"| {node['path']} | {node['type']} | {node['mean_timing_ms']:.3f} | {node['mean_rows']} |")
                        if not entry.get('operators'):report.append('No stable warm plan; inspect raw per-request profiles.')
    print('PLAN COMPARISON: query threads EC2-vs-Lambda (includes operator extra_info)')
    for query in queries:
        for threads in thread_counts:
            ec2=results[f'ec2/{query}/threads-{threads}/profile-True'].get('plan_signatures',[])
            lam=results[f'lambda/{query}/threads-{threads}/profile-True'].get('plan_signatures',[])
            same=len(ec2)==len(lam)==1 and ec2==lam
            verdict='same' if same else 'different_or_unstable; inspect profiles'
            comparisons[f'{query}/threads-{threads}']={'same_stable_plan':same,'ec2':ec2,'lambda':lam}
            print(query,threads,verdict)
    root=folder/'runs'/run_id
    expression_comparisons={};expression_backend_ratios={}
    if expression_study:
        print('EQUIVALENT EXPRESSIONS: pair backend original-ms rewritten-ms speedup (profiling off)')
        for original,rewrite in (('expr_mod32','expr_mask31'),('expr_mod97','expr_mul97')):
            for backend in ('ec2','lambda'):
                old=results[f'{backend}/{original}/threads-1/profile-False'].get('sql_ms')
                new=results[f'{backend}/{rewrite}/threads-1/profile-False'].get('sql_ms')
                if old and new:
                    expression_comparisons[f'{backend}/{original}']={'original_ms':old,'rewritten_ms':new,'speedup':old/new}
                    print(original,backend,f'{old:.3f}',f'{new:.3f}',f'{old/new:.3f}')
        print('BACKEND RATIOS: query Lambda/EC2 SQL elapsed (profiling off)')
        for query in queries:
            old=results[f'ec2/{query}/threads-1/profile-False'].get('sql_ms')
            new=results[f'lambda/{query}/threads-1/profile-False'].get('sql_ms')
            if old and new:
                expression_backend_ratios[query]=new/old;print(query,f'{new/old:.3f}')
    save(root/'summary.json',{'study':settings.get('study','operators'),'requests':len(records),'validated':sum(r['valid'] for r in records),
        'lambda_memory_mib':settings['lambda_memory_mib'],'excluded_initial_requests':sum(r['warmup'] for r in records),
        'cells':results,'plan_comparisons':comparisons,'expression_comparisons':expression_comparisons,'expression_backend_ratios':expression_backend_ratios,
        'scope':'Operator timers are aggregate profiling measurements, not OS CPU timers or additive wall components. cgroup deltas are exposed group counters over SQL; physical Lambda topology remains unknown.'})
    (root/'operators.md').write_text('\n'.join(report)+'\n')
    print('Saved:',root/'summary.json',root/'operators.md')



def native_answers(artifact):
    from .duckdb_overhead_native_build import bind,checksum,chase_reference
    metadata=artifact['native_calibration'];path=Path(metadata['build_dir'])/'calibration.so'
    if checksum(path)!=metadata['library_sha256']:raise ValueError('Local calibration library changed')
    lib=bind(path)
    # Full arithmetic checksums use the independently smoke-checked shared binary;
    # full pointer-chase answers use independent affine exponentiation.
    return {'native_arithmetic':int(lib.sebs_arithmetic(50000000,123456789)),
            'native_division':int(lib.sebs_division(10000000,123456789,97)),
            **{name:chase_reference(size//8,2000000,7) for name,size in (
                ('native_chase_32k',32768),('native_chase_1m',1048576),('native_chase_64m',67108864))}}


def valid_native(body,case,expected):
    specifications={'native_arithmetic':(50000000,0),'native_division':(10000000,0),
                    'native_chase_32k':(2000000,32768),'native_chase_1m':(2000000,1048576),
                    'native_chase_64m':(2000000,67108864)}
    if body.get('query')!=case['query'] or case['query'] not in specifications:return False
    steps,size=specifications[case['query']]
    config=body.get('configuration',{})
    if config!={'mode':'native','threads':1,'profile':False,'library_sha256':case['library_sha256'],
                'steps':steps,'working_set_bytes':size,'files':case['native_files']}:return False
    value=body.get('result',{}).get('checksum')
    if type(value) is not int or value!=expected:return False
    if type(body.get('environment',{}).get('first_request')) is not bool:return False
    measurements=body.get('measurement',{})
    if not all(k in measurements for k in ('setup_s','native_s','user_cpu_s','system_cpu_s')):return False
    if any(not isinstance(v,(int,float)) or not math.isfinite(v) or v<0 for v in measurements.values()):return False
    if measurements['native_s']<=0:return False
    app=body.get('app_handler_s')
    return isinstance(app,(float,int)) and math.isfinite(app) and app>=0


def summarize_native(folder,run_id,state,settings,records):
    if state['state']!='complete' or len(records)!=len(settings['cases']) or not all(r['valid'] for r in records):
        raise ValueError('Native study incomplete/invalid; inspect saved records; no retries')
    results={};ratios={}
    print('Single native thread, generic identical library. Times ms; ns/step is elapsed time, not CPU cycles.')
    print('path case warm cold native CPU CPU/wall ns/step setup major-faults input-blocks')
    for backend in ('ec2','lambda'):
        for query in NATIVE_CASES:
            selected=[r for r in records if not r['warmup'] and r['backend']==backend and r['query']==query]
            warm=[r for r in selected if not r['response']['environment']['first_request'] and not (
                (r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)]
            entry={'warm_samples':len(warm),'cold_samples':len(selected)-len(warm)}
            if warm:
                entry.update(native_ms=mean(r['response']['measurement']['native_s'] for r in warm)*1000,
                    cpu_ms=mean(sum(r['response']['measurement'][k] for k in ('user_cpu_s','system_cpu_s')) for r in warm)*1000,
                    setup_ms=mean(r['response']['measurement']['setup_s'] for r in warm)*1000,
                    client_ms=mean(r['client_s'] for r in warm)*1000,
                    major_faults=mean(r['response']['resources']['major_faults'] for r in warm),
                    input_blocks=mean(r['response']['resources']['input_blocks'] for r in warm))
                entry['cpu_per_wall']=entry['cpu_ms']/entry['native_ms']
                entry['ns_per_step']=mean(r['response']['measurement']['native_s']/r['response']['configuration']['steps'] for r in warm)*1e9
                entry['working_set_bytes']=warm[0]['response']['configuration']['working_set_bytes']
                entry['min_native_ms']=min(r['response']['measurement']['native_s'] for r in warm)*1000
                entry['max_native_ms']=max(r['response']['measurement']['native_s'] for r in warm)*1000
            results[f'{backend}/{query}']=entry
            print(backend,query,entry['warm_samples'],entry['cold_samples'],
                ' '.join(f'{entry[k]:.3f}' if k in entry else 'n/a' for k in ('native_ms','cpu_ms','cpu_per_wall','ns_per_step','setup_ms','major_faults','input_blocks')))
    print('Lambda/EC2 native elapsed ratios:')
    for query in NATIVE_CASES:
        e=results[f'ec2/{query}'].get('native_ms');l=results[f'lambda/{query}'].get('native_ms')
        if e and l:ratios[query]=l/e;print(query,f'{l/e:.3f}')
    save(folder/'runs'/run_id/'summary.json',{'study':'native','requests':len(records),'validated':sum(r['valid'] for r in records),
        'excluded_initial_requests':sum(r['warmup'] for r in records),'lambda_memory_mib':settings['lambda_memory_mib'],
        'cells':results,'lambda_over_ec2':ratios,'native_files':settings['cases'][0]['native_files'],
        'scope':'Identical generic native code, single thread. No DuckDB execution, SIMD dispatch, library calls or allocation in timed loops. Not a measurement of clock frequency, cycles or exact cache-level latency.'})



def summarize_scan_paths(folder,run_id,state,settings,records):
    if state['state']!='complete' or len(records)!=len(settings['cases']) or not all(r['valid'] for r in records):
        raise ValueError('Scan-path study incomplete/invalid; inspect raw records; no retries')
    results={};comparisons={};plans={};lines=[
        'Same SQL/columns; materialization occurs in setup, outside SQL timing. Compare full request costs separately.',
        'Operator timers aggregate profiling work and are not additive wall-time components.\n']
    print('Single thread, warm means ms. Materialization cost is in setup/client, not SQL. Profile-off is baseline.')
    print('path query mode profile warm excluded client setup SQL SQL-CPU major-faults input-blocks')
    for backend in ('ec2','lambda'):
        for query in REMAINING_OPERATOR_QUERIES:
            for mode in ('local','materialized'):
                for enabled in (False,True):
                    chosen=[r for r in records if not r['warmup'] and r['backend']==backend and r['query']==query and r['mode']==mode and r['profile']==enabled]
                    warm=[r for r in chosen if not r['response']['environment']['first_request'] and not (
                        (r.get('native_lambda') or {}).get('parsed',{}).get('initialization_ms') or 0)
                        and r['response'].get('preparation',{}).get('cache_hit') is True]
                    entry={'warm_samples':len(warm),'excluded_samples':len(chosen)-len(warm)}
                    if warm:
                        entry.update(client_ms=mean(r['client_s'] for r in warm)*1000,
                            setup_ms=mean(r['response']['measurement']['setup_s'] for r in warm)*1000,
                            sql_ms=mean(r['response']['measurement']['sql_fetch_s'] for r in warm)*1000,
                            sql_cpu_ms=mean(sum(r['response']['measurement'][k] for k in ('sql_user_cpu_s','sql_system_cpu_s')) for r in warm)*1000,
                            major_faults=mean(r['response']['sql_resources']['major_faults'] for r in warm),
                            input_blocks=mean(r['response']['sql_resources']['input_blocks'] for r in warm))
                        if enabled:
                            profiles=[r['response']['io']['operator_profile'] for r in warm]
                            entry['plan_signatures']=sorted({profile_signature(p) for p in profiles})
                            if len(entry['plan_signatures'])==1:
                                nodes=[profile_operators(p) for p in profiles]
                                entry['operators']=[{**{k:n[k] for k in ('path','type','extra_info')},
                                    'mean_timing_ms':mean(row[i]['timing_s'] for row in nodes)*1000,
                                    'rows':n['rows']} for i,n in enumerate(nodes[0])]
                            entry['peak_temp_bytes']=max(p.get('system',{}).get('peak_temp_dir_size',0) for p in profiles)
                    key=f'{backend}/{query}/{mode}/profile-{enabled}';results[key]=entry
                    print(backend,query,mode,enabled,entry['warm_samples'],entry['excluded_samples'],
                        ' '.join(f'{entry[k]:.3f}' if k in entry else 'n/a' for k in ('client_ms','setup_ms','sql_ms','sql_cpu_ms','major_faults','input_blocks')))
                    if enabled:
                        lines.append('\n'+key+'\n\n| Path | Operator | Mean timer ms | Rows |\n|---|---|---:|---:|')
                        for node in entry.get('operators',[]):lines.append(f"| {node['path']} | {node['type']} | {node['mean_timing_ms']:.3f} | {node['rows']} |")
    print('SCAN-PATH COMPARISON: query Parquet-gap-ms materialized-gap-ms Parquet-Lambda/EC2 materialized-Lambda/EC2')
    for query in REMAINING_OPERATOR_QUERIES:
        cells=[results[f'{b}/{query}/{m}/profile-False'].get('sql_ms') for b,m in (
            ('ec2','local'),('lambda','local'),('ec2','materialized'),('lambda','materialized'))]
        if all(v is not None and v>0 for v in cells):
            ep,lp,em,lm=cells
            comparisons[query]={'parquet_gap_ms':lp-ep,'materialized_gap_ms':lm-em,
                'parquet_lambda_over_ec2':lp/ep,'materialized_lambda_over_ec2':lm/em}
            print(query,' '.join(f'{v:.3f}' for v in comparisons[query].values()))
        for mode in ('local','materialized'):
            e=results[f'ec2/{query}/{mode}/profile-True'].get('plan_signatures',[])
            l=results[f'lambda/{query}/{mode}/profile-True'].get('plan_signatures',[])
            same=len(e)==len(l)==1 and e==l;plans[f'{query}/{mode}']={'same_stable_plan':same,'ec2':e,'lambda':l}
            print('PLAN',query,mode,'same' if same else 'different_or_unstable; inspect raw profiles')
    root=folder/'runs'/run_id
    save(root/'summary.json',{'study':'scan-paths','requests':len(records),'validated':sum(r['valid'] for r in records),
        'lambda_memory_mib':settings['lambda_memory_mib'],'excluded_initial_requests':sum(r['warmup'] for r in records),
        'cells':results,'comparisons':comparisons,'plan_comparisons':plans,
        'scope':'Same SQL/needed columns, local Parquet views versus materialized memory tables. Preparation is excluded from SQL timing but included in client time. Different storage layout/statistics/plans can contribute; not a pure decompression benchmark.'})
    (root/'operators.md').write_text('\n'.join(lines)+'\n')
    print('Saved:',root/'summary.json',root/'operators.md')



def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['start','status','collect','summarize','remote'])
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    parser.add_argument('--run-id',default='s3-profile-01')
    parser.add_argument('--repetitions',type=int,default=10)
    parser.add_argument('--lambda-memory-mib',type=int,choices=[2048,3008],default=2048)
    parser.add_argument('--study',choices=['profiles','local-vs-s3','threads','controls','operators','native','expressions','operators-remaining','scan-paths'],default='profiles')
    args=parser.parse_args()
    if not RUN_ID.fullmatch(args.run_id):parser.error('Use a short lowercase run ID')
    if args.command=='remote':remote(args.state_dir)
    elif args.command=='start':start(args.state_dir,args.run_id,args.repetitions,args.lambda_memory_mib,args.study)
    elif args.command=='status':status(args.state_dir,args.run_id)
    elif args.command=='collect':collect(args.state_dir,args.run_id)
    else:summarize(args.state_dir,args.run_id)


if __name__=='__main__':main()

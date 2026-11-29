"""Native whole-query request counters in one frozen CPU/memory container."""
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import sys


def save(path,data):
    tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(json.dumps(data,indent=2)+'\n');tmp.replace(path)


def run(folder):
    folder=Path(folder);settings=json.loads((folder/'settings.json').read_text())
    root=Path(settings['root']);config=json.loads((root/'config.json').read_text())
    state={'state':'checking','completed':0,'valid':0,'total':len(settings['profiles'])*3,'automatic_retries':False}
    records=[]
    try:
        if hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest()!=settings['config_sha256']:
            raise ValueError('Frozen config changed')
        for name,sha in config['package_members'].items():
            if hashlib.sha256((root/'package'/name).read_bytes()).hexdigest()!=sha:raise ValueError('Native package changed')
        sys.path[:0]=[str(root/'package'),str(root/'package/.python_packages/lib/site-packages')]
        import boto3
        credentials=boto3.Session(region_name=config['region']).get_credentials().get_frozen_credentials()
        if not credentials.token:raise ValueError('Expected temporary role credentials')
        cpu_max=Path('/sys/fs/cgroup/cpu.max').read_text().strip();memory_max=Path('/sys/fs/cgroup/memory.max').read_text().strip()
        first=settings['profiles'][0]
        if cpu_max!=str(first['container_cpus']*100000)+' 100000' or memory_max!=str(first['container_memory_mib']*1024*1024):
            raise ValueError('Container CPU/memory limits differ')
        os.environ.update(AWS_ACCESS_KEY_ID=credentials.access_key,AWS_SECRET_ACCESS_KEY=credentials.secret_key,
                          AWS_SESSION_TOKEN=credentials.token,AWS_REGION=config['region'],
                          AWS_LAMBDA_FUNCTION_MEMORY_SIZE=str(first['container_memory_mib']))
        import duckdb
        if duckdb.__version__!='2.0.0':raise ValueError('DuckDB version differs')
        from function import function as native
        for profile in settings['profiles']:
            if profile not in config['profiles'] or any(profile[k]!=first[k] for k in ('container_cpus','container_memory_mib','duckdb_memory_mb')):
                raise ValueError('Profile is not in this frozen memory group')
            for query in ('q6','q1','q12'):
                state.update(state='running',current={'query':query,'profile':profile['name']});save(folder/'status.json',state)
                event=copy.deepcopy(config['input'])
                event.update(queries=[query],threads=profile['threads'],memory_limit_mb=profile['duckdb_memory_mb'],
                             profile=True,s3_accounting=True)
                native.validate_event(event);response=native.handler(event)
                valid=rows_match(response['result']['queries'][query],settings['expected'][query])
                records.append({'query':query,'profile':profile,'valid':valid,'response':response,
                                'cpu_max':cpu_max,'memory_max':memory_max})
                save(folder/'records.json',records)
                if not valid or 's3_requests' not in response['measurement']['queries'][query]:raise ValueError('Invalid answer or missing counters')
                state['completed']+=1;state['valid']+=1;save(folder/'status.json',state)
        state.update(state='complete',current=None)
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error='Stopped; raw native exception omitted; no query retried')
    finally:
        save(folder/'records.json',records);save(folder/'status.json',state)
    return state


if __name__=='__main__':
    result=run(sys.argv[1]);print(json.dumps(result),flush=True)
    raise SystemExit(0 if result['state']=='complete' else 1)

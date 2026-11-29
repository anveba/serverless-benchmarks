"""Run the native SeBS CLI and mirror its result files; never invoke Lambda here."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time

FILES=['sql-parallel/status.json','sql-parallel/trace.json','sql-parallel/tasks.json',
       'sql-parallel/runs.json','sql-parallel/invocations.json','sql-parallel/task-journal.jsonl','out.log']


def save(path,value):
    temporary=path.with_suffix(path.suffix+'.tmp')
    temporary.write_text(json.dumps(value,indent=2)+'\n')
    temporary.replace(path)


def native_command(root,job):
    return [str(root/'venv/bin/sebs'),'experiment','invoke','sql-parallel',
            '--config',str(job/'config.json'),'--attachment',str(job/'attachment.json'),
            '--output-dir',str(job/'out')]


def run(job):
    import boto3
    job=Path(job)
    settings=json.loads((job/'job.json').read_text())
    root=Path('/opt/sebs-parallel/native')
    s3=boto3.client('s3',region_name=settings['region'])
    state={'state':'checking','run_id':settings['run_id'],'automatic_retries':False,
           'native_cli':True,'started_at':datetime.now(timezone.utc).isoformat()}
    sent={}
    def upload():
        paths=[('driver-status.json',job/'driver-status.json'),('cli.log',job/'cli.log')]
        paths += [(name,job/'out'/name) for name in FILES]
        for name,path in paths:
            if not path.exists():continue
            body=path.read_bytes()
            if name.endswith('.jsonl'):
                # A concurrent append may be incomplete; mirror complete records only.
                body=body[:body.rfind(b'\n')+1]
            signature=hashlib.sha256(body).hexdigest()
            if sent.get(name)==signature:continue
            s3.put_object(Bucket=settings['bucket'],Key=settings['report_prefix']+name,Body=body)
            sent[name]=signature
    try:
        for name,expected in settings['source_members'].items():
            if hashlib.sha256((root/'repo'/name).read_bytes()).hexdigest()!=expected:
                raise ValueError('Prepared SeBS source differs: '+name)
        state.update(state='running',command=native_command(root,job))
        save(job/'driver-status.json',state)
        with (job/'cli.log').open('w') as log:
            process=subprocess.Popen(state['command'],cwd=root/'repo',stdout=log,stderr=subprocess.STDOUT)
            state['pid']=process.pid
            save(job/'driver-status.json',state)
            while process.poll() is None:
                # A telemetry failure must not kill/retry an already running query.
                try:upload()
                except Exception as error:print('Progress upload:',type(error).__name__,flush=True)
                time.sleep(5)
            return_code=process.wait()
        native=job/'out/sql-parallel/status.json'
        result=json.loads(native.read_text()) if native.exists() else {}
        state.update(return_code=return_code,native_status=result)
        if return_code!=0 or result.get('state')!='complete':
            raise RuntimeError('Native SeBS run failed; inspect cli.log and native task records; no query retried')
        state['state']='complete'
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__,error=str(error))
        raise
    finally:
        state['finished_at']=datetime.now(timezone.utc).isoformat()
        save(job/'driver-status.json',state)
        upload()


if __name__=='__main__':run(sys.argv[1])

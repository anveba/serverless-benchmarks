"""Build a shared diagnostic ZIP in AWS Python 3.12; no AWS calls or deployment."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid
from zipfile import ZipFile, ZIP_DEFLATED

from .duckdb_overhead import check_data, digest

BASE_IMAGE = 'public.ecr.aws/lambda/python:3.12'
BUILD = r'''
set -euo pipefail
export HOME=/tmp PYTHONDONTWRITEBYTECODE=1
python -m pip install --no-cache-dir --target /work/package duckdb==2.0.0 boto3==1.43.123
export PYTHONPATH=/work/package
python - <<'PY_BUILD'
import importlib.metadata
import json
from pathlib import Path
import platform
import sys
import duckdb
import duckdb_overhead_entry as app
with duckdb.connect(config={'extension_directory':'/work/package/duckdb_extensions','home_directory':'/tmp'}) as con:
    con.execute("INSTALL httpfs FROM 'https://extensions.duckdb.org'")
    con.execute('LOAD httpfs')
    extensions=con.execute("SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded").fetchall()
path=Path('/tmp/diagnostic-smoke.parquet')
with duckdb.connect() as con:
    con.execute("""COPY (SELECT * FROM (VALUES
        (100.0, 0.06, DATE '1994-06-01', 10), (200.0, 0.05, DATE '1994-07-01', 20))
        AS t(l_extendedprice,l_discount,l_shipdate,l_quantity)) TO ? (FORMAT PARQUET)""",[str(path)])
manifest_path=Path('/work/package/manifest.json')
original=manifest_path.read_text()
try:
    manifest_path.write_text(json.dumps({'files':[{'table':'lineitem','path':str(path)}]}))
    first=app.handler({'query':'noop'},None)
    assert first['result']['ok'] and first['environment']['first_request']
    for profile in (False,True):
        result=app.handler({'query':'q6','mode':'local','profile':profile},None)
        assert result['result']['queries']['q6']==[[16.0]], result
        assert not result['environment']['first_request']
finally:
    manifest_path.write_text(original)
metadata={'python':sys.version,'architecture':platform.machine(),'duckdb':duckdb.__version__,
    'extensions':extensions,'packages':{d.metadata['Name']:d.version for d in importlib.metadata.distributions(path=['/work/package'])},
    'offline_smoke':'noop and local Q6 profile off/on passed','benchmark_queries':0}
Path('/work/runtime.json').write_text(json.dumps(metadata,indent=2)+'\n')
print('ARTIFACT_SMOKE_OK: DuckDB 2.0.0; local Q6 off/on answers match; no AWS access')
PY_BUILD
'''


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + '\n')


def manifest(data, plan):
    return {'region':plan['region'],'bucket':plan['bucket'],'scale_factor':1,
        'files':[{'table':f['table'],'name':f['name'],'sha256':f['sha256'],'bytes':f['bytes'],
                  'key':'inputs/sf1/'+f['table']+'/'+f['name'],
                  'path':'/tmp/sebs-overhead-data/'+f['table']+'/'+f['name']} for f in data['files']]}


def build(folder):
    data=check_data(folder)
    preflights=sorted((folder/'preflights').glob('*.json'))
    if not preflights:raise ValueError('Run the read-only preflight first')
    preflight=json.loads(preflights[-1].read_text())
    if preflight['quota_headroom'] is not True:raise ValueError('Confirmed quota headroom required')
    parent=Path(__file__).parent
    sources={name:parent/name for name in ('duckdb_overhead_runner.py','duckdb_overhead_entry.py')}
    sources['queries.py']=Path(__file__).resolve().parents[2]/'benchmarks/700.analytics/710.sql-query/python/queries.py'
    if (digest(sources['duckdb_overhead_runner.py'])!=preflight['source_sha256']['runner']
            or digest(sources['queries.py'])!=preflight['source_sha256']['queries']):
        raise ValueError('Runner/SQL changed since preflight; run a fresh read-only preflight')
    plan_path=folder/'deployment-plan.json'
    if plan_path.exists():
        plan=json.loads(plan_path.read_text())
        if (plan['input_manifest_sha256']!=digest(folder/'local-data.json')
                or plan['account']!=preflight['account'] or plan['region']!=preflight['region']):
            raise ValueError('Inputs differ from frozen deployment plan')
    else:
        token=uuid.uuid4().hex
        plan={'owner':token,'region':preflight['region'],'account':preflight['account'],
              'bucket':'sebs-duckdb-diagnostic-'+preflight['account']+'-'+token[:12],
              'stack_name':'sebs-duckdb-diagnostic-'+token[:12],
              'function_name':'sebs-duckdb-diagnostic-'+token[:12],
              'preflight':preflight,'input_manifest_sha256':digest(folder/'local-data.json')}
        save(plan_path,plan)
    build_root=folder/'build'
    if build_root.exists():raise ValueError('Build directory already exists; inspect build-status.json before retrying.')
    package=build_root/'package';package.mkdir(parents=True,exist_ok=False)
    for name,path in sources.items():shutil.copyfile(path,package/name)
    save(package/'manifest.json',manifest(data,plan))
    save(build_root/'build-status.json',{'state':'building','started_at':datetime.now(timezone.utc).isoformat()})
    try:
        subprocess.run(['docker','pull','--platform','linux/amd64',BASE_IMAGE],check=True)
        image=json.loads(subprocess.check_output(['docker','image','inspect',BASE_IMAGE],text=True))[0]
        if image.get('Architecture')!='amd64' or image.get('Os')!='linux':
            raise ValueError('Expected Linux amd64 build image')
        save(build_root/'base-image.json',{k:image.get(k) for k in ('Id','RepoDigests','Architecture','Os')})
        command=['docker','run','--rm','--platform','linux/amd64','--entrypoint','/bin/bash',
                 '--user',str(os.getuid())+':'+str(os.getgid()),
                 '--mount','type=bind,src='+str(build_root.resolve())+',dst=/work',
                 '--env','PYTHONDONTWRITEBYTECODE=1','--workdir','/work',image['Id'],'-lc',BUILD]
        # Do not forward host AWS credentials into the build container.
        subprocess.run(command,check=True)
        files=sorted(p for p in package.rglob('*') if p.is_file() and '__pycache__' not in p.parts)
        unpacked=sum(p.stat().st_size for p in files)
        if unpacked>=250*1024**2:raise ValueError('Package exceeds Lambda uncompressed ZIP limit')
        archive=build_root/'diagnostic.zip'
        with ZipFile(archive,'w',compression=ZIP_DEFLATED) as target:
            for path in files:target.write(path,path.relative_to(package).as_posix())
        runtime=json.loads((build_root/'runtime.json').read_text())
        result={'state':'complete','archive':str(archive.resolve()),'archive_sha256':digest(archive),
            'archive_bytes':archive.stat().st_size,'unpacked_bytes':unpacked,
            'sources':{name:digest(package/name) for name in sources},'runtime':runtime,
            'manifest_sha256':digest(package/'manifest.json'),'base_image_id':image['Id'],
            'completed_at':datetime.now(timezone.utc).isoformat(),'resources_created':0,'benchmark_queries':0}
        save(build_root/'build-status.json',result)
        print('Artifact:',archive,'size MB:',round(archive.stat().st_size/1e6,2))
        print('SHA256:',result['archive_sha256'])
        print('Python:',runtime['python'].split()[0],'DuckDB:',runtime['duckdb'])
        print('No AWS resources created or benchmark queries executed.')
    except BaseException as error:
        save(build_root/'build-status.json',{'state':'failed','error':type(error).__name__+': '+str(error)})
        raise


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    args=parser.parse_args();build(args.state_dir)


if __name__=='__main__':main()

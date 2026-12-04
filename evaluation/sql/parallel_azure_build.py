"""Build Azure's native 710 package locally; preserve the measured AWS SQL core.

No service-principal variables are forwarded to the build container. This uses
SeBS Azure.package_code for the final archive; it creates no cloud resources.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
IMAGE = 'python:3.12.16-slim-bookworm'
BUILD = r'''
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
python -m pip install --no-cache-dir --target /work/package/.python_packages/lib/site-packages duckdb==2.0.0 azure-storage-blob==12.10.0 six==1.17.0
export PYTHONPATH=/work/package/.python_packages/lib/site-packages
export PLATFORM=AZURE TARGET_ARCHITECTURE=x64
cd /work/package
bash package.sh /work/package/.python_packages/lib/site-packages
python - <<'AZURE_OFFLINE_CHECK'
import hashlib,importlib.metadata,importlib.util,json,platform,shutil,sys,types
from pathlib import Path
import duckdb,six
from azure.storage.blob import BlobServiceClient
assert six.__version__=='1.17.0'
assert duckdb.__version__=='2.0.0'
base=Path('/work/package');extensions=base/'.python_packages/lib/site-packages/duckdb_extensions'
with duckdb.connect(config={'extension_directory':str(extensions),'autoinstall_known_extensions':False}) as con:
    con.execute('LOAD azure')
    con.execute("SET azure_transport_option_type='curl'")
    extension=con.execute("SELECT extension_name,extension_version FROM duckdb_extensions() WHERE extension_name='azure' AND loaded").fetchall()
    assert len(extension)==1
    fixture=Path('/tmp/azure-package-fixture.parquet')
    con.execute("COPY (SELECT * FROM (VALUES (100.0,0.06,DATE '1994-06-01',10),(200.0,0.05,DATE '1994-07-01',20)) AS t(l_extendedprice,l_discount,l_shipdate,l_quantity)) TO ? (FORMAT PARQUET)",[str(fixture)])
package=types.ModuleType('check_native');package.__path__=[str(base)]
storage=types.ModuleType('check_native.storage')
class FakeStorage:
    @staticmethod
    def get_instance():return FakeStorage()
    def download(self,bucket,key,destination):shutil.copyfile(fixture,destination)
storage.storage=FakeStorage
sys.modules.update({'check_native':package,'check_native.storage':storage})
spec=importlib.util.spec_from_file_location('check_native.function',base/'function.py')
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
result=module.handler({'bucket':{'bucket':'sebs-benchmarks-offline','output':'out'},'tables':{'lineitem':['lineitem/input.parquet']},'queries':['q6'],'access_mode':'download','threads':2,'memory_limit_mb':1536,'profile':False})
assert result['result']['queries']['q6']==[[16.0]],result
state={'state':'passed','python':platform.python_version(),'architecture':platform.machine(),'duckdb':duckdb.__version__,
       'azure_extension':extension,'offline_q6_valid':True,'cloud_calls':0,'cloud_queries':0,
       'packages':{d.metadata['Name']:d.version for d in importlib.metadata.distributions(path=[str(base/'.python_packages/lib/site-packages')])},
       'core_sha256':{name:hashlib.sha256((base/name).read_bytes()).hexdigest() for name in ('function.py','queries.py')}}
Path('/work/build-metadata.json').write_text(json.dumps(state,indent=2)+'\n')
print('AZURE_ARTIFACT_OFFLINE_OK: original native core, DuckDB 2.0.0, Azure extension load and local Q6; no cloud access')
AZURE_OFFLINE_CHECK
'''


def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    temporary=path.with_suffix(path.suffix+'.tmp');temporary.write_text(json.dumps(value,indent=2)+'\n');temporary.replace(path)


def frozen_sources(root=ROOT):
    root=Path(root)
    plan=json.loads((root/'results/sql-parallel-aws-ec2-scale/plan.json').read_text())
    archive=root/'cache-sql-parallel-aws/710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
    if hashlib.sha256(archive.read_bytes()).hexdigest()!=plan['package_sha256']:
        raise ValueError('Original AWS package identity differs')
    members={}
    with ZipFile(archive) as package:
        for name in ('function.py','queries.py'):
            path=root/'benchmarks/700.analytics/710.sql-query/python'/name
            if package.read('function/'+name)!=path.read_bytes():raise ValueError('Measured core source changed: '+name)
            members[name]=hashlib.sha256(path.read_bytes()).hexdigest()
    return members,archive



def verify_archive(artifact,original):
    with ZipFile(artifact) as azure, ZipFile(original) as aws:
        for name in ('function.py','queries.py'):
            if azure.read('handler/'+name)!=aws.read('function/'+name):raise ValueError('Packaged core changed')
        native=[n for n in aws.namelist() if n.endswith('.so') and ('_duckdb' in n or n.startswith('duckdb/'))]
        if not native:raise ValueError('Missing frozen DuckDB native library')
        for name in native:
            target=name if name.startswith('.python_packages/lib/site-packages/') else '.python_packages/lib/site-packages/'+name
            if aws.read(name)!=azure.read(target):raise ValueError('DuckDB native library differs from AWS')
    return native


def build(folder,root=ROOT):
    root=Path(root);folder=Path(folder);members,original=frozen_sources(root)
    if folder.exists() and any(folder.iterdir()):raise ValueError('Build already recorded; inspect before retrying in a fresh directory')
    folder.mkdir(parents=True,exist_ok=True);package=folder/'package';package.mkdir()
    for name in ('function.py','queries.py','package.sh','requirements.txt'):
        shutil.copyfile(root/'benchmarks/700.analytics/710.sql-query/python'/name,package/name)
    for name in ('handler.py','storage.py','blob_accounting.py'):
        shutil.copyfile(root/'benchmarks/wrappers/azure/python'/name,package/name)
        (package/name).chmod(0o644)
    (package/'__init__.py').touch()
    state={'state':'building','started_at':datetime.now(timezone.utc).isoformat(),'core_sha256':members,
           'cloud_calls':0,'benchmark_queries_submitted':0}
    save(folder/'status.json',state)
    try:
        import docker
        client=docker.from_env(timeout=600)
        print('Pulling local Python build image...',flush=True)
        selected=client.images.pull(IMAGE,platform='linux/amd64');image=selected.attrs
        if image['Architecture']!='amd64' or image['Os']!='linux':raise ValueError('Build image architecture differs')
        save(folder/'image.json',{k:image.get(k) for k in ('Id','RepoDigests','Architecture','Os')})
        container=client.containers.run(image=image['Id'],command=['-c',BUILD],entrypoint='/bin/bash',
            platform='linux/amd64',mem_limit='2048m',nano_cpus=2000000000,
            user=str(os.getuid())+':'+str(os.getgid()),
            volumes={str(folder.resolve()):{'bind':'/work','mode':'rw'}},detach=True)
        save(folder/'container.json',{'id':container.id,'image':image['Id'],'scope':'Local offline build only'})
        try:
            with (folder/'build.log').open('wb') as log:
                for chunk in container.logs(stream=True):
                    log.write(chunk);print(chunk.decode(errors='replace'),end='',flush=True)
            result=container.wait()
            if result['StatusCode']!=0:raise RuntimeError('Local build failed; inspect build.log')
        finally:container.remove(force=True)
        metadata=json.loads((folder/'build-metadata.json').read_text())
        if metadata['core_sha256']!=members or metadata['state']!='passed':raise ValueError('Container core parity/smoke differs')
        from sebs.azure.azure import Azure
        from sebs.sebs_types import Language
        Azure.package_code(None,str(package),Language.PYTHON,'3.12','x64','710.sql-query',False)
        artifact=package/'710.sql-query.zip'
        verify_archive(artifact,original)
        state.update(state='complete',archive=str(artifact),sha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),
                     bytes=artifact.stat().st_size,finished_at=datetime.now(timezone.utc).isoformat(),
                     native_duckdb_library_matches_aws=True,hosting_memory_mb=4096,
                     duckdb_threads=2,duckdb_memory_mb=1536,timeout_s=300)
        save(folder/'status.json',state)
        print('Native SeBS Azure package ready:',artifact,'MB:',round(state['bytes']/1e6,2))
        print('Original AWS core and DuckDB native library match; no cloud resources or benchmark invocations.')
    except BaseException as error:
        state.update(state='failed',error_type=type(error).__name__);save(folder/'status.json',state);raise
    return state


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir',type=Path,default=ROOT/'results/sql-parallel-azure/build')
    args=parser.parse_args();build(args.output_dir)


if __name__=='__main__':main()

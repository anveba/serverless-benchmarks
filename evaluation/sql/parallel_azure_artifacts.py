"""Build scoped private VM bundles; never include deployment-login credentials."""
from datetime import datetime,timezone
import hashlib
from importlib.metadata import version
import io
import json
import os
from pathlib import Path
import secrets
import tarfile
from zipfile import ZipFile

from evaluation.sql.parallel_azure_bootstrap import install_script
from evaluation.sql.parallel_sebs_driver import bundle as source_bundle

ROOT=Path(__file__).resolve().parents[2]


def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def build(plan,node,folder,storage_connection,service_token,image):
    folder=Path(folder);folder.mkdir(parents=True,exist_ok=True)
    destination=folder/(node['name']+'.tgz')
    if destination.exists():raise ValueError('Private bundle already exists; inspect before changing')
    os.chmod(folder,0o700)
    profiles=plan['profiles'][node['profile_kind']]
    config={'package_sha256':plan['package_sha256'],'input_identity':plan['input_identity'],
            'worker_index':node['worker'],'server_ip':node['ip'],'input':plan['input'],
            'profiles':profiles,'stage_prefix':'azure-stage-'+plan['owner'][:12],'max_workers':32,
            'settings':plan['settings'],'region':plan['region']}
    with ZipFile(plan['archive']) as archive:
        names=('handler/function.py','handler/queries.py','handler/storage.py','handler/blob_accounting.py',
               '.python_packages/lib/site-packages/_duckdb.abi3.so')
        config['package_members']={name:hashlib.sha256(archive.read(name)).hexdigest() for name in names}
    if '\n' in storage_connection or '\n' in service_token:raise ValueError('Unsafe private environment value')
    environment='STORAGE_CONNECTION_STRING='+storage_connection+'\nSEBS_SERVICE_TOKEN='+service_token+'\n'
    generated={'config.json':json.dumps(config,indent=2).encode(),'private.env':environment.encode(),
               'install.py':install_script(node,image,profiles[0]).encode()}
    runtime=['parallel_azure_runtime.py','parallel_ec2_runtime.py','parallel_ec2_cluster_runtime.py',
             'parallel_ec2_cluster_worker.py','parallel_azure_safety.py']
    if node['role']=='driver':
        source=folder/'source.tar.gz'
        if not source.exists():source_bundle(ROOT,source)
        # Keep the saved AWS coordinator requirements and explicitly add Azure
        # transport/identity dependencies. Full resolved versions are recorded
        # by the actual driver installation before attachment checks.
        requirements=(ROOT/'results/sql-parallel-aws-ec2/native-sebs/requirements.txt').read_text()
        requirements+='\nazure-storage-blob==12.10.0\nazure-identity==1.25.1\nazure-cosmos==4.17.1\npycurl==7.45.7\n'
        generated['requirements.txt']=requirements.encode()
    with tarfile.open(destination,'w:gz') as output:
        for name,data in generated.items():
            entry=tarfile.TarInfo(name);entry.size=len(data);entry.mode=0o600
            output.addfile(entry,io.BytesIO(data))
        output.add(plan['archive'],arcname='package.zip',recursive=False)
        for name in runtime:
            output.add(ROOT/'evaluation/sql'/name,arcname='runtime/'+name,recursive=False)
        if node['role']=='driver':
            with tarfile.open(source,'r:gz') as source_archive:
                for member in source_archive.getmembers():
                    data=source_archive.extractfile(member) if member.isfile() else None
                    member.name='repo/'+member.name
                    output.addfile(member,data)
    os.chmod(destination,0o600)
    return {'path':str(destination.resolve()),'sha256':digest(destination),'bytes':destination.stat().st_size,
            'key':'bootstrap/'+plan['owner']+'/'+plan['package_sha256'][:12]+'/'+node['name']+'.tgz','contains_private_runtime_environment':True}

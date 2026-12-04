"""Publish a counter-only ZIP revision after preserving primary-run provenance."""
import argparse,copy,hashlib,json,shutil,stat
from pathlib import Path
from zipfile import ZipFile
from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_publish import publish
from sebs.azure.control import AzureControl
ROOT=Path(__file__).resolve().parents[2]

def package_revision(old,destination,source,permissions_only=False):
 with ZipFile(old) as before,ZipFile(destination,'w') as after:
  for info in before.infolist():
   updated=copy.copy(info)
   if info.filename=='handler/blob_accounting.py':updated.create_system=3;updated.external_attr=(stat.S_IFREG|0o644)<<16
   after.writestr(updated,source.read_bytes() if info.filename=='handler/blob_accounting.py' else before.read(info.filename))
 with ZipFile(old) as before,ZipFile(destination) as after:
  if before.namelist()!=after.namelist():raise ValueError('Unexpected ZIP member changes')
  changed=[n for n in before.namelist() if before.read(n)!=after.read(n)]
  if changed!=([] if permissions_only else ['handler/blob_accounting.py']):raise ValueError('Revision must change only the optional counter')
  if after.getinfo('handler/blob_accounting.py').external_attr>>16 & 0o444 != 0o444:raise ValueError('Counter must be readable by the non-root Function worker')
 return changed

def revision(cli,folder,permissions_only=False):
 plan=json.loads((folder/'plan.json').read_text());owned(cli,plan)
 name='process-counter-permissions-01' if permissions_only else 'process-counter-01'
 history=folder/'revisions'/name;history.mkdir(parents=True,exist_ok=True)
 if (history/'publication-after.json').exists():raise ValueError('Counter revision already published; inspect rather than resubmit')
 if (history/'plan-before.json').exists():raise ValueError('Counter revision submission already recorded; inspect its receipts')
 source=ROOT/'benchmarks/wrappers/azure/python/blob_accounting.py';old=Path(plan['archive']);oldsha=hashlib.sha256(old.read_bytes()).hexdigest()
 if oldsha!=plan['package_sha256']:raise ValueError('Original frozen ZIP differs')
 destination=folder/('build-'+name)/'710.sql-query.zip';destination.parent.mkdir(exist_ok=True)
 changed=package_revision(old,destination,source,permissions_only)
 newsha=hashlib.sha256(destination.read_bytes()).hexdigest();codekey='packages/process-counter/'+newsha+'/710.sql-query.zip'
 save(destination.parent/'status.json',{'state':'built','primary_package_sha256':oldsha,'sha256':newsha,'changed_entries':changed,
   'all_sql_engine_wrapper_dependency_bytes_unchanged':True,'scope':'Counter-only revision; inactive in primary profile-off path'})
 for name in ('plan.json','publication.json','uploaded-objects.json'):shutil.copyfile(folder/name,history/(name.removesuffix('.json')+'-before.json'))
 key=cli.run(['storage','account','keys','list','-g',plan['resource_group'],'-n',plan['code_account']])[0]['value'];cli.secrets.append(key)
 blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key).get_blob_client('artifacts',codekey)
 with destination.open('rb') as stream:blob.upload_blob(stream,overwrite=False,metadata={'sebs_sha256':newsha})
 head=blob.get_blob_properties()
 if hashlib.sha256(blob.download_blob().readall()).hexdigest()!=newsha:raise ValueError('Remote counter-only revision differs')
 uploaded=json.loads((folder/'uploaded-objects.json').read_text())
 for row in uploaded['objects']:
  if row['account']==plan['code_account']:row.update(key=codekey,sha256=newsha,bytes=head.size,etag=str(head.etag))
 plan.update(archive=str(destination.resolve()),package_sha256=newsha,code_key=codekey,primary_package_sha256=plan.get('primary_package_sha256',oldsha),
  diagnostic_counter_revision={'previous':plan.get('diagnostic_counter_revision'),'changed_entries':changed,'read_permissions':'0644','reason':'Bound counter file descriptors in a separate helper process; primary SQL and engine bytes unchanged'})
 save(folder/'uploaded-objects.json',uploaded);save(folder/'plan.json',plan)
 (folder/'publication.json').unlink()
 metadata=publish(cli,plan,folder);save(history/'publication-after.json',metadata)
 print('Counter-only revision published; original primary ZIP and publication preserved. No SQL submitted.')

def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--credentials-file',type=Path,required=True);a.add_argument('--permissions-only',action='store_true');x=a.parse_args();credentials(x.credentials_file)
 plan=json.loads((x.state_dir/'plan.json').read_text())
 with AzureControl(plan['subscription']) as c:revision(c,x.state_dir,x.permissions_only)
if __name__=='__main__':main()

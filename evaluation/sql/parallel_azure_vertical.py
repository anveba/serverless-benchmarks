"""Receipt-backed larger Azure VM treatments using the same frozen AWS case order."""
import argparse
from datetime import datetime,timedelta,timezone
import hashlib,json
from pathlib import Path
from azure.storage.blob import BlobServiceClient
from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_safety import scope,timestamp
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_artifacts import build
from evaluation.sql.parallel_azure_bootstrap import bootstrap
from evaluation.sql.parallel_azure_templates import machines
from evaluation.sql.parallel_azure_jobs import stage,ROOT
from sebs.azure.control import AzureControl


def node(plan,cpus):
 if cpus not in (16,32):raise ValueError('Expected 16 or 32 vCPUs')
 return {'name':'parallel-vertical-'+str(cpus),'role':'worker','worker':1,'ip':'10.78.0.'+str(70+(cpus==32)),
         'size':plan['vm_sizes']['vertical'+str(cpus)],'profile_kind':'vertical'+str(cpus)}


def launch(cli,plan,folder,cpus):
 owned(cli,plan);n=node(plan,cpus)
 safety=json.loads((folder/'safety-before-driver.json').read_text())
 if timestamp(safety['hard_stop_utc'])<datetime.now(timezone.utc)+timedelta(minutes=30):raise ValueError('Insufficient guarded runtime')
 usage={x['name']['value'].lower():x for x in cli.run(['vm','list-usage','--location',plan['region']])}
 for name in ('cores','standarddsv5family'):
  if int(usage[name]['currentValue'])+cpus>int(usage[name]['limit']):raise ValueError('VM quota exhausted')
 ips=cli.run(['network','public-ip','list','--resource-group',plan['resource_group']])
 if len(ips)>=19:raise ValueError('Reviewed 19-IP study limit reached')
 launchplan=dict(json.loads((folder/'launch-plan.json').read_text()),**plan)
 private=folder/'private'
 key=cli.run(['storage','account','keys','list','-g',plan['resource_group'],'-n',plan['data_account']])[0]['value'];cli.secrets.append(key)
 connection='DefaultEndpointsProtocol=https;AccountName='+plan['data_account']+';AccountKey='+key+';EndpointSuffix=core.windows.net'
 token=json.loads((private/'access.json').read_text())['service_token']
 image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
 artifact=build(launchplan,n,private,connection,token,image)
 key=cli.run(['storage','account','keys','list','-g',plan['resource_group'],'-n',plan['code_account']])[0]['value'];cli.secrets.append(key)
 blob=BlobServiceClient('https://'+plan['code_account']+'.blob.core.windows.net',credential=key).get_blob_client('artifacts',artifact['key'])
 with Path(artifact['path']).open('rb') as stream:blob.upload_blob(stream,overwrite=False,metadata={'sebs_sha256':artifact['sha256']})
 if hashlib.sha256(blob.download_blob().readall()).hexdigest()!=artifact['sha256']:raise ValueError('Bootstrap hash differs')
 document=machines(launchplan,[n],lambda p,n:bootstrap(p,n,artifact,safety),(datetime.now(timezone.utc)+timedelta(minutes=90)).strftime('%H%M'))
 save(folder/('vertical-'+str(cpus)+'-node.json'),n)
 deploy(cli,plan,folder,'parallel-vertical-'+str(cpus),document)
 print('Larger VM requested; no SQL submitted')


def configure(cli,plan,folder,cpus,batch):
 from evaluation.sql.parallel_azure_pool import HEALTH
 from evaluation.sql.parallel_azure_jobs import blobs
 import tarfile
 n=node(plan,cpus)
 profiles=plan['profiles']['vertical'+str(cpus)]
 profile=next(x for x in profiles if (x['name']=='small-memory-t2')==(batch=='small'))
 image=json.loads((folder/'build-sdk-01/image.json').read_text())['RepoDigests'][0]
 code="""import json,subprocess
from pathlib import Path
root=Path('/opt/sebs-parallel')
config=json.loads((root/'config.json').read_text());profile=PROFILE
assert profile in config['profiles']
# Reconfigure only the container allocation between recorded memory batches.
subprocess.run(['docker','rm','-f','sebs-parallel'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
args=['docker','run','-d','--name','sebs-parallel','--restart','unless-stopped','--network','host',
 '--cpus',str(profile['container_cpus']),'--memory',str(profile['container_memory_mib'])+'m',
 '--memory-swap',str(profile['container_memory_mib'])+'m','--env-file',str(root/'private.env'),
 '-e','TMPDIR=/scratch/tmp','-v',str(root)+':/study:ro','-v','/mnt/sebs-scratch:/scratch',IMAGE,
 'python','/study/runtime/parallel_azure_runtime.py','--root','/study','--profile',profile['name']]
subprocess.run(['mountpoint','-q','/mnt/sebs-scratch'],check=True)
subprocess.run(args,check=True,stdout=subprocess.DEVNULL)
print('ALLOCATION_CONFIGURED')
""".replace('PROFILE',repr(profile)).replace('IMAGE',repr(image))
 response=cli.run(['vm','run-command','invoke','-g',plan['resource_group'],'-n',n['name'],'--command-id','RunShellScript','--scripts',"python3 - <<'PROFILE'\n"+code+"\nPROFILE"])
 save(folder/('vertical-'+str(cpus)+'-'+batch+'-configuration.json'),response)
 if 'ALLOCATION_CONFIGURED' not in '\n'.join(x.get('message','') for x in response.get('value',[])):raise ValueError('Inspect failed allocation configuration')
 request={'nodes':[n],'account':plan['code_account'],'report':'readiness/vertical-'+str(cpus)+'-'+batch+'.json'}
 script="python3 - <<'HEALTH'\nCONFIG="+repr(request)+'\n'+HEALTH+'\nHEALTH'
 response=cli.run(['vm','run-command','invoke','-g',plan['resource_group'],'-n',plan['driver_name'],'--command-id','RunShellScript','--scripts',script])
 report=json.loads(blobs(cli,plan).get_blob_client('reports',request['report']).download_blob().readall())
 save(folder/('vertical-'+str(cpus)+'-'+batch+'-readiness.json'),report)
 if report['ready']!=1:raise ValueError('Larger VM application not ready; inspect without queries')
 health=report['workers']['1']['health']
 with tarfile.open(folder/'private'/(n['name']+'.tgz'),'r:gz') as archive:config=json.load(archive.extractfile('config.json'))
 expected={'worker':1,'package_sha256':plan['package_sha256'],'input_identity':plan['input_identity'],
  'active_container_cpus':cpus,'active_container_memory_mib':profile['container_memory_mib'],'query_memory_mb':profile['duckdb_memory_mb'],
  'config_sha256':hashlib.sha256(json.dumps(config,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
  'runtime_sha256':hashlib.sha256(Path(__file__).with_name('parallel_azure_runtime.py').read_bytes()).hexdigest()}
 if any(health.get(k)!=v for k,v in expected.items()):raise ValueError('Larger VM allocation/package differs')
 n.update(health=expected,instance_id=scope(plan)+'/providers/Microsoft.Compute/virtualMachines/'+n['name'])
 save(folder/('vertical-'+str(cpus)+'-'+batch+'-ready-node.json'),n)
 print('Larger VM private access and frozen allocation verified; no SQL')


def job(cli,plan,folder,cpus,batch,runid,diagnostic=False,only=None):
 n=json.loads((folder/('vertical-'+str(cpus)+'-'+batch+'-ready-node.json')).read_text())
 if batch not in ('small','aggregate') or cpus==32 and batch=='small':raise ValueError('Unsupported memory batch')
 source=ROOT/('results/sql-parallel-aws-ec2-vertical-paid/runs/vertical-01/'+batch+'/settings.json' if cpus==16 else
              'results/sql-parallel-aws-ec2-vertical-32/runs/vertical-32-01/aggregate/settings.json')
 aws=json.loads(source.read_text());allowed={x['name']:x for x in plan['profiles']['vertical'+str(cpus)]}
 cases=[]
 for case in aws['cases']:
  if allowed.get(case['profile']['name'])!=case['profile']:raise ValueError('AWS and Azure profile allocations differ')
  if diagnostic and case['repetition']!=1:continue
  cases.append(dict(case,mode='single',workers=1))
 if only is not None:
  if not diagnostic:raise ValueError('Subsets are diagnostic-only')
  cases=[c for c in cases if (c['query'],c['profile']['name']) in only]
  if len(cases)!=len(only):raise ValueError('Unknown diagnostic subset')
 uploaded=json.loads((folder/'uploaded-objects.json').read_text())
 settings={'mode':'vm','nodes':[n],'cases':cases,'input':plan['input'],'expected':plan['expected'],
  'input_objects':[{k:v for k,v in x.items() if k not in ('account','container')} for x in uploaded['objects'] if x['account']==plan['data_account']],
  'stage_prefix':'azure-stage-'+plan['owner'][:12],'source_campaign_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),
  'measurement_use':'Blob diagnostic' if diagnostic else 'profile-off vertical performance','blob_accounting':diagnostic}
 stage(cli,plan,folder,runid,settings,{})


def main():
 parser=argparse.ArgumentParser(description=__doc__)
 parser.add_argument('command',choices=('launch','configure','job'));parser.add_argument('--cpus',type=int,required=True)
 parser.add_argument('--batch',choices=('small','aggregate'),default='aggregate');parser.add_argument('--run-id')
 parser.add_argument('--diagnostic',action='store_true');parser.add_argument('--state-dir',type=Path,required=True)
 parser.add_argument('--credentials-file',type=Path,required=True);a=parser.parse_args()
 credentials(a.credentials_file);p=json.loads((a.state_dir/'plan.json').read_text())
 with AzureControl(p['subscription']) as c:
  if a.command=='launch':launch(c,p,a.state_dir,a.cpus)
  elif a.command=='configure':configure(c,p,a.state_dir,a.cpus,a.batch)
  else:job(c,p,a.state_dir,a.cpus,a.batch,a.run_id,a.diagnostic)

if __name__=='__main__':main()

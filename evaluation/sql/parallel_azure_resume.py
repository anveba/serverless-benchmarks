"""Restore owned stopped workers without reloading inputs or submitting SQL."""
import argparse,json
from concurrent.futures import ThreadPoolExecutor,as_completed
from pathlib import Path
from datetime import datetime,timedelta,timezone
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_safety import scope,timestamp
from evaluation.sql.parallel_azure_plan import save
from sebs.azure.control import AzureControl

MOUNTS=r'''set -eu
docker stop sebs-parallel >/dev/null
python3 - <<'MOUNTS'
import json,subprocess
from pathlib import Path
device='/dev/disk/azure/scsi1/lun0'
assert subprocess.check_output(['blockdev','--getsize64',device],text=True).strip()=='32212254720'
assert subprocess.check_output(['blkid','-o','value','-s','TYPE',device],text=True).strip()=='ext4'
uuid=subprocess.check_output(['blkid','-o','value','-s','UUID',device],text=True).strip()
f=Path('/etc/fstab');text=f.read_text()
if ' /mnt/sebs-scratch ' not in text:f.write_text(text+'\nUUID='+uuid+' /mnt/sebs-scratch ext4 defaults 0 2\n')
if subprocess.run(['mountpoint','-q','/mnt/sebs-scratch']).returncode:subprocess.run(['mount','/mnt/sebs-scratch'],check=True)
Path('/mnt/sebs-scratch/tmp').mkdir(exist_ok=True)
drop=Path('/etc/systemd/system/docker.service.d/sebs-scratch.conf');drop.parent.mkdir(exist_ok=True)
drop.write_text('[Unit]\nRequiresMountsFor=/mnt/sebs-scratch\n')
subprocess.run(['systemctl','daemon-reload'],check=True)
print(json.dumps({'scratch_mounted':True,'persistent_mount':True,'benchmark_queries':0}))
MOUNTS
docker start sebs-parallel >/dev/null
'''


def workers(cli,plan,folder,command):
 owned(cli,plan)
 if timestamp(json.loads((folder/'safety-before-driver.json').read_text())['hard_stop_utc'])<datetime.now(timezone.utc)+timedelta(minutes=30):raise ValueError('Insufficient guarded runtime')
 nodes=json.loads((folder/'nodes-8.json').read_text());target=folder/'worker-resume-01';target.mkdir(exist_ok=True)
 if command=='start':
  for n in nodes:
   vm=cli.run(['vm','show','-g',plan['resource_group'],'-n',n['name']])
   if vm.get('tags',{}).get('sebs.parallel.owner')!=plan['owner']:raise ValueError('Worker owner differs')
   cli.run(['vm','start','-g',plan['resource_group'],'-n',n['name'],'--no-wait'],json_output=False)
   schedule=scope(plan)+'/providers/Microsoft.DevTestLab/schedules/shutdown-computevm-'+n['name']+'?api-version=2018-09-15'
   live=cli.run(['rest','--method','get','--uri',schedule]);live['properties']['dailyRecurrence']['time']=(datetime.now(timezone.utc)+timedelta(minutes=90)).strftime('%H%M')
   cli.document(['rest','--method','put','--uri',schedule],{k:live[k] for k in ('location','tags','properties') if k in live})
  print('Eight existing workers restarting; fallback shutdown schedules renewed; no SQL.')
 else:
  def apply(n):
   response=cli.run(['vm','run-command','invoke','-g',plan['resource_group'],'-n',n['name'],'--command-id','RunShellScript','--scripts',MOUNTS])
   save(target/(n['name']+'.json'),response)
   passed='"scratch_mounted": true' in '\n'.join(x.get('message','') for x in response.get('value',[]))
   return n['name'],passed
  with ThreadPoolExecutor(max_workers=4) as pool:
   results=[f.result() for f in as_completed([pool.submit(apply,n) for n in nodes])]
  save(target/'mount-status.json',{'workers':results,'all_ready':all(x[1] for x in results)})
  for name,ready in results:print(name,'persistent scratch:',ready)
  if not all(x[1] for x in results):raise ValueError('A scratch restoration failed; inspect saved response')


def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('command',choices=('start','mounts'))
 a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--credentials-file',type=Path,required=True)
 x=a.parse_args();credentials(x.credentials_file);p=json.loads((x.state_dir/'plan.json').read_text())
 with AzureControl(p['subscription']) as c:workers(c,p,x.state_dir,x.command)

if __name__=='__main__':main()

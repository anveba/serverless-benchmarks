"""Secret-free cloud-init plus managed-identity artifact bootstrap for study VMs."""
import base64
import hashlib
import json
from pathlib import Path
import shlex


FETCH = r'''
import hashlib,json,tarfile,time
from pathlib import Path
from urllib.request import Request,build_opener,ProxyHandler
from urllib.parse import urlencode
from urllib.error import HTTPError
root=Path('/opt/sebs-parallel');root.mkdir(parents=True,exist_ok=True)
opener=build_opener(ProxyHandler({}))
query=urlencode({'api-version':'2018-02-01','resource':'https://storage.azure.com/'})
url='https://'+CONFIG['account']+'.blob.core.windows.net/artifacts/'+CONFIG['key']
for attempt in range(40):
    try:
        with opener.open(Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query,headers={'Metadata':'true'}),timeout=15) as response:
            token=json.load(response)['access_token']
        with opener.open(Request(url,headers={'Authorization':'Bearer '+token,'x-ms-version':'2021-12-02'}),timeout=60) as response:
            payload=response.read()
        break
    except HTTPError as error:
        if error.code not in (400,403,404) or attempt==39:raise
        time.sleep(15)
else:raise RuntimeError('Managed-identity artifact access unavailable')
if hashlib.sha256(payload).hexdigest()!=CONFIG['sha256']:raise ValueError('Private runtime bundle differs')
path=root/'bundle.tgz';path.write_bytes(payload)
with tarfile.open(path,'r:gz') as archive:
    if any(Path(m.name).is_absolute() or '..' in Path(m.name).parts or m.issym() or m.islnk() for m in archive.getmembers()):
        raise ValueError('Unsafe runtime bundle')
    archive.extractall(root,filter='data')
(root/'private.env').chmod(0o600)
'''


def bootstrap(plan,node,artifact,safety):
    root=Path(__file__).resolve().parent
    watchdog=(root/'parallel_azure_safety.py').read_bytes()
    config={k:safety[k] for k in ('owner','subscription','resource_group','hard_stop_utc','lease_until_utc')}
    request={'account':plan['code_account'],'key':artifact['key'],'sha256':artifact['sha256']}
    if node['role']=='driver':
        guard='''cat > /etc/systemd/system/sebs-study-watchdog.service <<'UNIT'
[Unit]
Description=Owned SeBS study cleanup deadline
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
ExecStart=/usr/bin/python3 /opt/sebs-parallel/watchdog.py /opt/sebs-parallel/watchdog.json /opt/sebs-parallel/lease.json
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now sebs-study-watchdog.service
'''
    else:guard=''
    return '''#!/bin/bash
set -euo pipefail
umask 077
mkdir -p /opt/sebs-parallel
python3 - <<'SEBS_EARLY_GUARD'
import base64,json
from pathlib import Path
root=Path('/opt/sebs-parallel')
(root/'watchdog.py').write_bytes(base64.b64decode('''+repr(base64.b64encode(watchdog).decode())+'''))
config=json.loads('''+repr(json.dumps(config))+''')
(root/'watchdog.json').write_text(json.dumps(config))
(root/'lease.json').write_text(json.dumps(config))
SEBS_EARLY_GUARD
'''+guard+'''
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq docker.io python3 ca-certificates
systemctl enable --now docker
# Touch only the attached, initially empty LUN0; never format an OS device.
device=/dev/disk/azure/scsi1/lun0
for attempt in $(seq 1 30); do test -b "$device" && break; sleep 2; done
test -b "$device"
test "$(blockdev --getsize64 "$device")" = "32212254720"
if test -z "$(blkid -o value -s TYPE "$device" || true)"; then mkfs.ext4 -q "$device"; fi
test "$(blkid -o value -s TYPE "$device")" = ext4
mkdir -p /mnt/sebs-scratch
uuid=$(blkid -o value -s UUID "$device")
if ! grep -q " /mnt/sebs-scratch " /etc/fstab; then echo "UUID=$uuid /mnt/sebs-scratch ext4 defaults 0 2" >> /etc/fstab; fi
mount "$device" /mnt/sebs-scratch
mkdir -p /mnt/sebs-scratch/tmp
mkdir -p /etc/systemd/system/docker.service.d
cat > /etc/systemd/system/docker.service.d/sebs-scratch.conf <<'MOUNT_UNIT'
[Unit]
RequiresMountsFor=/mnt/sebs-scratch
MOUNT_UNIT
systemctl daemon-reload
python3 - <<'SEBS_PRIVATE_ARTIFACT'
CONFIG='''+repr(request)+'''
'''+FETCH+'''
SEBS_PRIVATE_ARTIFACT
python3 /opt/sebs-parallel/install.py
'''


def install_script(node,image,profile=None):
    """Installer receives its private env from the MI-readable bundle, not ARM."""
    values={'role':node['role'],'ip':node['ip'],'image':image,'profile':profile}
    return 'CONFIG='+repr(values)+'\n'+r'''
import hashlib,json,os,subprocess,zipfile
from pathlib import Path
root=Path('/opt/sebs-parallel')
config=json.loads((root/'config.json').read_text())
package=root/'package';package.mkdir(exist_ok=True)
archive=root/'package.zip'
if hashlib.sha256(archive.read_bytes()).hexdigest()!=config['package_sha256']:raise ValueError('Package hash differs')
with zipfile.ZipFile(archive) as zip:
    if any(Path(n).is_absolute() or '..' in Path(n).parts for n in zip.namelist()):raise ValueError('Unsafe package')
    zip.extractall(package)
subprocess.run(['docker','pull',CONFIG['image']],check=True)
if CONFIG['role']=='driver':
    (root/'coordinator-site').mkdir(exist_ok=True)
    subprocess.run(['docker','run','--rm','--network','host','-v',str(root)+':/study',CONFIG['image'],
        'python','-m','pip','install','--prefer-binary','--target','/study/coordinator-site','-r','/study/requirements.txt'],check=True)
    freeze=subprocess.check_output(['docker','run','--rm','-e','PYTHONPATH=/study/coordinator-site','-v',str(root)+':/study',CONFIG['image'],'python','-m','pip','freeze','--path','/study/coordinator-site'],text=True)
    (root/'installed-requirements.txt').write_text(freeze)
    result={'status':'DRIVER_DEPENDENCIES_READY','benchmark_queries_submitted':0}
else:
    p=CONFIG['profile']
    args=['docker','run','-d','--name','sebs-parallel','--restart','unless-stopped','--network','host',
        '--cpus',str(p['container_cpus']),'--memory',str(p['container_memory_mib'])+'m',
        '--memory-swap',str(p['container_memory_mib'])+'m','--env-file',str(root/'private.env'),
        '-e','TMPDIR=/scratch/tmp','-v',str(root)+':/study:ro','-v','/mnt/sebs-scratch:/scratch',
        CONFIG['image'],'python','/study/runtime/parallel_azure_runtime.py','--root','/study','--profile',p['name']]
    subprocess.run(args,check=True)
    result={'status':'WORKER_INSTALLED','benchmark_queries_submitted':0,'profile':p}
(root/'install-result.json').write_text(json.dumps(result,indent=2))
print(json.dumps(result),flush=True)
'''

"""Owned service activation; memory switches occur outside measured queries."""
import json
from pathlib import Path
import shlex
import subprocess
from datetime import datetime,timezone


def docker_command(root,config,profile,inspect=False):
    root=Path(root)
    if profile not in config['profiles']:raise ValueError('Unknown frozen resource profile')
    command=['docker','run','--rm','--platform','linux/amd64','--network','host',
             '--cpus',str(profile['container_cpus']),'--memory',str(profile['container_memory_mib'])+'m',
             '--memory-swap',str(profile['container_memory_mib'])+'m',
             '--entrypoint','/var/lang/bin/python','-e','PYTHONDONTWRITEBYTECODE=1',
             '-e','AWS_DEFAULT_REGION='+config['region'],
             '--mount','type=bind,src='+str(root)+',dst='+str(root)+',readonly','-w',str(root/'package')]
    if not inspect:command[3:3]=['--name','sebs-sql-vertical','--label','sebs.sql.vertical.owner='+config['owner']]
    command += [config['container_image'],str(root/'parallel_ec2_vertical_runtime.py'),
                '--root',str(root),'--profile',profile['name']]
    if inspect:command.append('--inspect')
    return command


def activate(root,profile_name):
    root=Path(root);config=json.loads((root/'config.json').read_text())
    profile=next((p for p in config['profiles'] if p['name']==profile_name),None)
    if profile is None:raise ValueError('Unknown frozen profile')
    unit_path=Path('/etc/systemd/system/sebs-sql-vertical.service')
    if unit_path.exists() and str(root) not in unit_path.read_text():raise ValueError('Foreign service unit')
    old=subprocess.run(['docker','inspect','--format','{{ index .Config.Labels "sebs.sql.vertical.owner" }}','sebs-sql-vertical'],
                       text=True,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
    if old.returncode==0 and old.stdout.strip()!=config['owner']:raise ValueError('Foreign container')
    if unit_path.exists():subprocess.run(['systemctl','stop','sebs-sql-vertical.service'],check=True)
    command=docker_command(root,config,profile)
    unit='[Unit]\nDescription=Owned SeBS larger-VM SQL worker\nAfter=docker.service network-online.target\nRequires=docker.service\n[Service]\nRestart=on-failure\nRestartSec=3\nExecStartPre=-/usr/bin/docker rm -f sebs-sql-vertical\nExecStart='+shlex.join(command)+'\nExecStop=/usr/bin/docker stop sebs-sql-vertical\n[Install]\nWantedBy=multi-user.target\n'
    unit_path.write_text(unit)
    subprocess.run(['systemctl','daemon-reload'],check=True)
    subprocess.run(['systemctl','enable','--now','sebs-sql-vertical.service'],check=True)
    record={'profile':profile,'activated_at':datetime.now(timezone.utc).isoformat(),'benchmark_queries_submitted':0}
    (root/'activation.json').write_text(json.dumps(record,indent=2))
    return record

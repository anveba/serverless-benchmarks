"""Frozen profile boundaries, real container limits and query-free installation."""
import copy
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock,patch
from evaluation.sql.parallel_ec2_vertical import profiles
from evaluation.sql import parallel_ec2_vertical_runtime as runtime
from evaluation.sql import parallel_ec2_vertical_service as service
from evaluation.sql import parallel_ec2_vertical_install as install


def config():
    return {'owner':'owned','region':'us-east-1','server_ip':'10.0.0.1','container_image':'pinned@sha256:hash',
            'profiles':profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2}),
            'input':{'bucket':{'bucket':'owned'},'tables':{}},'package_sha256':'package','secret_id':'secret'}


class InstallTests(unittest.TestCase):
    def test_only_frozen_queries_and_same_memory_group_are_accepted(self):
        c=config();native=SimpleNamespace(validate_event=Mock(),handler=Mock(return_value={'result':{'queries':{'q6':[[1]]}}}))
        credentials=Mock();credentials.get_frozen_credentials.return_value=SimpleNamespace(access_key='key',secret_key='secret',token='token')
        app=runtime.Application(c,c['profiles'][1],native,credentials)
        with patch.dict(os.environ,{}):result=app.execute({'query':'q6','profile':'aggregate-eight-t16'})
        self.assertTrue(result['first_request'])
        event=native.handler.call_args.args[0]
        self.assertEqual(event['threads'],16)
        self.assertEqual(event['memory_limit_mb'],12288)
        self.assertFalse(event['profile']);self.assertFalse(event['s3_accounting'])
        for bad in [{'query':'q6','profile':'small-memory-t2'}, {'query':'q6','profile':'arbitrary'},
                    {'query':'q6','profile':'aggregate-eight-t16','threads':99}]:
            with self.assertRaises(ValueError):app.execute(bad)
        native.handler.assert_called_once()
        self.assertNotIn('threads',c['input'])

    def test_docker_caps_and_readonly_package_mount(self):
        c=config()
        for p in [c['profiles'][0],c['profiles'][1]]:
            command=service.docker_command('/owned',c,p)
            self.assertEqual(command[:3],['docker','run','--rm'])
            self.assertEqual(command[command.index('--cpus')+1],'16')
            self.assertEqual(command[command.index('--memory')+1],str(p['container_memory_mib'])+'m')
            self.assertEqual(command[command.index('--memory-swap')+1],str(p['container_memory_mib'])+'m')
            self.assertIn('type=bind,src=/owned,dst=/owned,readonly',command)
            self.assertEqual(command[command.index('--name')+1],'sebs-sql-vertical')
            inspect=service.docker_command('/owned',c,p,inspect=True)
            self.assertNotIn('--name',inspect);self.assertEqual(inspect[-1],'--inspect')
        bad=copy.deepcopy(c['profiles'][0]);bad['container_memory_mib']=1
        with self.assertRaises(ValueError):service.docker_command('/owned',c,bad)

    def test_installer_compiles_and_readiness_binds_profile_and_source(self):
        compile(install.remote_program(install.REMOTE,{}),'vertical-install','exec')
        c=config()
        plan={**c,'profiles':c['profiles'],'input_objects':[]}
        hashes={'parallel_ec2_vertical_runtime.py':'runtime','parallel_ec2_runtime.py':'base'}
        frozen,health=install.config_and_health(plan,'i-owned','10.0.0.1',{'function.py':'hash'},hashes)
        self.assertEqual(health['cpu_max'],'1600000 100000')
        self.assertEqual(health['memory_max'],str(3008*1024*1024))
        self.assertEqual(health['profile']['name'],'small-memory-t2')
        self.assertNotIn('native.handler(',install.REMOTE)
        self.assertIn('for profile in memory_groups.values()',install.REMOTE)
        self.assertIn('host_cpu_topology',install.REMOTE)
        self.assertEqual(frozen['package_members'],{'function.py':'hash'})


if __name__=='__main__':unittest.main()

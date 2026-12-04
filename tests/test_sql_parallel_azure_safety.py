from datetime import datetime,timedelta,timezone
import copy
import io
import json
import unittest
from evaluation.sql.parallel_azure_safety import prepare, renew, due, scope, delete_owned
from evaluation.sql.parallel_azure_templates import foundation, function, machines
from evaluation.sql.parallel_azure_bootstrap import bootstrap, install_script


class SafetyTests(unittest.TestCase):
    def setUp(self):
        self.now=datetime(2026,12,3,21,tzinfo=timezone.utc)
        self.plan={'owner':'a'*32,'subscription':'12345678-1234-1234-1234-123456789012','resource_group':'sebs-parallel-'+'a'*12,
          'region':'swedencentral','stop_before_utc':'2026-12-08T00:00:00Z','spend_ceiling_usd':100,
          'code_account':'codeaccount','data_account':'dataaccount','driver_ip':'10.78.0.4','input':{'bucket':{'bucket':'inputs'}},
          'vnet':'parallel-vnet','subnet':'workers','function_name':'fn','function_plan':'fc',
          'prices':{'USD':{'vm_hourly':{'Standard_D2s_v5':.12,'Standard_D16s_v5':.84,'Standard_D32s_v5':1.66},
          'records':{'function_compute':{'retailPrice':.000026},'function_requests':{'retailPrice':.000004}}}}}
    def test_hard_stop_and_budget(self):
        c=prepare(self.plan,self.now)
        self.assertLess(c['reservation_usd']['total'],80)
        self.assertFalse(c['watchdog_deployed'])
        self.assertTrue(due(c,now=self.now+timedelta(hours=1)))
    def test_renewal_cannot_cross_hard_stop(self):
        c=prepare(self.plan,self.now)
        lease=renew(c,90,self.now+timedelta(hours=2))
        self.assertTrue(due(c,lease,self.now+timedelta(hours=3)))
        self.assertFalse(due(c,lease,self.now+timedelta(hours=2,minutes=30)))
    def test_foreign_lease_does_not_extend(self):
        c=prepare(self.plan,self.now);lease=dict(c,owner='b'*32,lease_until_utc='2026-12-08T00:00:00Z')
        self.assertTrue(due(c,lease,self.now+timedelta(hours=1)))
    def test_foreign_group_rejected(self):
        p=dict(self.plan,resource_group='unrelated')
        with self.assertRaises(ValueError):scope(p)
    def test_expired_credit_rejected(self):
        with self.assertRaises(ValueError):prepare(self.plan,self.now+timedelta(days=6))
    def test_excessive_rates_rejected(self):
        p=copy.deepcopy(self.plan);p['prices']['USD']['vm_hourly']['Standard_D32s_v5']=100
        with self.assertRaises(ValueError):prepare(p,self.now)
    def test_delete_checks_live_owner(self):
        calls=[]
        def opener(request,timeout):
            calls.append(request.get_method())
            return io.BytesIO(json.dumps({'id':scope(self.plan),'tags':{'sebs.parallel.owner':'b'*32}}).encode())
        with self.assertRaises(ValueError):delete_owned(self.plan,'private-token',opener)
        self.assertEqual(calls,['GET'])
    def test_foundation_denies_public_blob_and_worker_access(self):
        d=foundation(self.plan)
        accounts=[r for r in d['resources'] if r['type']=='Microsoft.Storage/storageAccounts']
        self.assertEqual(len(accounts),2)
        self.assertTrue(all(not r['properties']['allowBlobPublicAccess'] for r in accounts))
        self.assertEqual(accounts[0]['kind'],'StorageV2')
        nsg=[r for r in d['resources'] if r['name']=='parallel-worker-nsg'][0]
        self.assertEqual(nsg['properties']['securityRules'][0]['properties']['sourceAddressPrefix'],'10.78.0.4/32')
    def test_function_allocations_and_closed_ingress(self):
        d=function(self.plan)
        app=[r for r in d['resources'] if r['type']=='Microsoft.Web/sites'][0]['properties']
        scale=app['functionAppConfig']['scaleAndConcurrency']
        self.assertEqual(scale['instanceMemoryMB'],4096)
        self.assertEqual(scale['maximumInstanceCount'],32)
        self.assertEqual(scale['alwaysReady'],[])
        self.assertEqual(app['siteConfig']['ipSecurityRestrictions'],[])
        self.assertEqual(app['siteConfig']['ipSecurityRestrictionsDefaultAction'],'Deny')

    def test_vm_allocations_and_scoped_driver_role(self):
        p=dict(self.plan,zone='1',resolved_image='Canonical:ubuntu-24_04-lts:server:24.04.202611170',ssh_public_key='ssh-rsa public')
        nodes=[{'name':'parallel-driver','role':'driver','ip':'10.78.0.4','size':'Standard_D2s_v5'}]
        d=machines(p,nodes,lambda p,n:'#!/bin/bash\ntrue','2300')
        vm=[r for r in d['resources'] if r['type']=='Microsoft.Compute/virtualMachines'][0]
        self.assertEqual(vm['properties']['storageProfile']['dataDisks'][0]['caching'],'None')
        roles=[r for r in d['resources'] if r['type']=='Microsoft.Authorization/roleAssignments']
        control=[r for r in roles if 'scope' not in r]
        self.assertTrue(all(not r.get('scope','').startswith('[resourceId') for r in roles))
        self.assertEqual(len(control),1)
        self.assertNotIn('roleAssignments/write',str(d))
        schedules=[r for r in d['resources'] if r['type']=='Microsoft.DevTestLab/schedules']
        self.assertEqual(schedules[0]['properties']['dailyRecurrence']['time'],'2300')
    def test_latest_image_refused(self):
        p=dict(self.plan,zone='1',resolved_image='Canonical:ubuntu-24_04-lts:server:latest',ssh_public_key='public')
        with self.assertRaises(ValueError):machines(p,[{'name':'worker','role':'worker','ip':'10.78.0.5','size':'Standard_D2s_v5'}],lambda p,n:'true','2300')
    def test_installer_compiles_and_bootstrap_has_no_login_secret(self):
        n={'role':'driver','ip':'10.78.0.4'}
        compile(install_script(n,'python@sha256:fixed'),'<installer>','exec')
        s=bootstrap(self.plan,n,{'key':'private/bundle.tgz','sha256':'a'*64},prepare(self.plan,self.now))
        self.assertIn('systemctl enable --now sebs-study-watchdog.service',s)
        self.assertNotIn('AZURE_SECRET_PASSWORD',s)
        self.assertIn('sebs-parallel-',s)


if __name__=='__main__':unittest.main()

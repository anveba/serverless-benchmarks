"""ARM templates for the owned Azure SQL study; no embedded credential values."""
SCHEMA = 'https://schema.management.azure.com/schemas/2019-04-01/deploymentTemplate.json#'


def resource_id(kind, *names):
    return "[resourceId('" + kind + "'," + ','.join("'" + n + "'" for n in names) + ')]'


def document(resources, outputs=None):
    return {'$schema': SCHEMA, 'contentVersion': '1.0.0.0', 'resources': resources, 'outputs': outputs or {}}


def resource(plan, resource_type, name, api, properties, **extra):
    return {'type': resource_type, 'name': name, 'apiVersion': api, 'location': plan['region'],
            'tags': {'sebs.parallel.owner': plan['owner']}, 'properties': properties, **extra}


def foundation(plan):
    resources = []
    for account in (plan['code_account'], plan['data_account']):
        resources.append(resource(plan, 'Microsoft.Storage/storageAccounts', account, '2023-05-01',
            {'minimumTlsVersion': 'TLS1_2', 'supportsHttpsTrafficOnly': True, 'allowBlobPublicAccess': False,
             'accessTier': 'Hot', 'allowSharedKeyAccess': True}, sku={'name': 'Standard_LRS'}, kind='StorageV2'))
        names = ('artifacts', 'reports') if account == plan['code_account'] else (plan['input']['bucket']['bucket'],)
        for name in names:
            resources.append({'type': 'Microsoft.Storage/storageAccounts/blobServices/containers',
                'name': account + '/default/' + name, 'apiVersion': '2023-05-01',
                'dependsOn': [resource_id('Microsoft.Storage/storageAccounts', account)], 'properties': {'publicAccess': 'None'}})
    for name, worker in [('parallel-driver-nsg', False), ('parallel-worker-nsg', True)]:
        rules = []
        if worker:
            rules.append({'name': 'private-driver', 'properties': {'priority': 100, 'direction': 'Inbound',
                'access': 'Allow', 'protocol': 'Tcp', 'sourceAddressPrefix': plan['driver_ip'] + '/32',
                'sourcePortRange': '*', 'destinationAddressPrefix': '*', 'destinationPortRange': '8081'}})
        rules.append({'name': 'deny-other-inbound', 'properties': {'priority': 200, 'direction': 'Inbound',
            'access': 'Deny', 'protocol': '*', 'sourceAddressPrefix': '*', 'sourcePortRange': '*',
            'destinationAddressPrefix': '*', 'destinationPortRange': '*'}})
        resources.append(resource(plan, 'Microsoft.Network/networkSecurityGroups', name, '2023-11-01', {'securityRules': rules}))
    resources.append(resource(plan, 'Microsoft.Network/virtualNetworks', plan['vnet'], '2023-11-01',
        {'addressSpace': {'addressPrefixes': ['10.78.0.0/16']},
         'subnets': [{'name': plan['subnet'], 'properties': {'addressPrefix': '10.78.0.0/24'}}]}))
    return document(resources)


def connection(account):
    return "[concat('DefaultEndpointsProtocol=https;AccountName=" + account + ";AccountKey=',listKeys(resourceId('Microsoft.Storage/storageAccounts','" + account + "'),'2023-05-01').keys[0].value,';EndpointSuffix=core.windows.net')]"


def function(plan, driver_public_ip=None):
    settings = {'AzureWebJobsStorage': connection(plan['code_account']),
        'DEPLOYMENT_STORAGE_CONNECTION_STRING': connection(plan['code_account']),
        'STORAGE_CONNECTION_STRING': connection(plan['data_account']), 'SEBS_PARALLEL': '1',
        'PYTHON_THREADPOOL_THREAD_COUNT': '1',
        'AzureFunctionsJobHost__functionTimeout': '00:05:00'}
    server = resource_id('Microsoft.Web/serverfarms', plan['function_plan'])
    restrictions = [] if driver_public_ip is None else [{'name': 'cloud-driver', 'action': 'Allow',
        'priority': 100, 'ipAddress': driver_public_ip + '/32'}]
    site = {'serverFarmId': server, 'httpsOnly': True, 'publicNetworkAccess': 'Enabled',
        'functionAppConfig': {'runtime': {'name': 'python', 'version': '3.12'},
            'deployment': {'storage': {'type': 'blobContainer',
                'value': 'https://' + plan['code_account'] + '.blob.core.windows.net/artifacts',
                'authentication': {'type': 'StorageAccountConnectionString',
                    'storageAccountConnectionStringName': 'DEPLOYMENT_STORAGE_CONNECTION_STRING'}}},
            'scaleAndConcurrency': {'maximumInstanceCount': 32, 'instanceMemoryMB': 4096,
                'alwaysReady': [], 'triggers': {'http': {'perInstanceConcurrency': 1}}}},
        'siteConfig': {'appSettings': [{'name': k, 'value': v} for k, v in settings.items()],
            'ipSecurityRestrictionsDefaultAction': 'Deny', 'scmIpSecurityRestrictionsUseMain': False,
            'ipSecurityRestrictions': restrictions}}
    return document([
        resource(plan, 'Microsoft.Web/serverfarms', plan['function_plan'], '2024-04-01',
            {'reserved': True}, kind='functionapp', sku={'name': 'FC1', 'tier': 'FlexConsumption'}),
        resource(plan, 'Microsoft.Web/sites', plan['function_name'], '2024-04-01', site,
            kind='functionapp,linux', dependsOn=[server])])


def role(plan, suffix, target, definition, principal, depends):
    value = {'type': 'Microsoft.Authorization/roleAssignments', 'apiVersion': '2022-04-01',
        'name': "[guid(resourceGroup().id,'"+suffix+"')]", 'dependsOn': depends,
        'properties': {'principalId': principal, 'principalType': 'ServicePrincipal',
            'roleDefinitionId': "[subscriptionResourceId('Microsoft.Authorization/roleDefinitions','"+definition+"')]"}}
    if target is not None:value['scope']=target
    return value


def machines(plan, nodes, bootstrap, shutdown_time):
    """Build a reviewed batch; caller freezes absolute shutdown time per receipt."""
    import base64
    resources=[]
    for node in nodes:
        name=node['name'];driver=node['role']=='driver'
        disk=resource_id('Microsoft.Compute/disks',name+'-scratch')
        resources.append(resource(plan,'Microsoft.Compute/disks',name+'-scratch','2024-03-02',
            {'creationData':{'createOption':'Empty'},'diskSizeGB':30,'diskIOPSReadWrite':3000,'diskMBpsReadWrite':125},
            sku={'name':'PremiumV2_LRS'},zones=[plan['zone']]))
        public=resource_id('Microsoft.Network/publicIPAddresses',name+'-ip')
        resources.append(resource(plan,'Microsoft.Network/publicIPAddresses',name+'-ip','2023-11-01',
            {'publicIPAllocationMethod':'Static'},sku={'name':'Standard'},zones=[plan['zone']]))
        nic=resource_id('Microsoft.Network/networkInterfaces',name+'-nic')
        resources.append(resource(plan,'Microsoft.Network/networkInterfaces',name+'-nic','2023-11-01',
            {'networkSecurityGroup':{'id':resource_id('Microsoft.Network/networkSecurityGroups','parallel-driver-nsg' if driver else 'parallel-worker-nsg')},
             'ipConfigurations':[{'name':'private','properties':{'privateIPAllocationMethod':'Static','privateIPAddress':node['ip'],
                'subnet':{'id':resource_id('Microsoft.Network/virtualNetworks/subnets',plan['vnet'],plan['subnet'])},
                'publicIPAddress':{'id':public,'deleteOption':'Delete'}}}]},dependsOn=[public]))
        vm=resource_id('Microsoft.Compute/virtualMachines',name)
        image=plan['resolved_image'].split(':')
        if len(image)!=4 or image[-1]=='latest':raise ValueError('Exact Ubuntu image version is required')
        resources.append(resource(plan,'Microsoft.Compute/virtualMachines',name,'2024-03-01',{
            'hardwareProfile':{'vmSize':node['size']},
            'storageProfile':{'imageReference':dict(zip(('publisher','offer','sku','version'),image)),
                'osDisk':{'createOption':'FromImage','diskSizeGB':32,'deleteOption':'Delete','caching':'None','managedDisk':{'storageAccountType':'Premium_LRS'}},
                'dataDisks':[{'lun':0,'name':name+'-scratch','createOption':'Attach','caching':'None','deleteOption':'Delete','managedDisk':{'id':disk}}]},
            'osProfile':{'computerName':name,'adminUsername':'sebsadmin','customData':base64.b64encode(bootstrap(plan,node).encode()).decode(),
                'linuxConfiguration':{'disablePasswordAuthentication':True,'provisionVMAgent':True,
                    'ssh':{'publicKeys':[{'path':'/home/sebsadmin/.ssh/authorized_keys','keyData':plan['ssh_public_key']}]}}},
            'networkProfile':{'networkInterfaces':[{'id':nic,'properties':{'primary':True,'deleteOption':'Delete'}}]},
            'securityProfile':{'securityType':'TrustedLaunch','uefiSettings':{'secureBootEnabled':True,'vTpmEnabled':True}}},
            dependsOn=[nic,disk],identity={'type':'SystemAssigned'},zones=[plan['zone']]))
        principal="[reference(resourceId('Microsoft.Compute/virtualMachines','"+name+"'),'2024-03-01','Full').identity.principalId]"
        for container,definition in [('artifacts','2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'),('reports','ba92f5b4-2d11-453d-a403-e96b0029c9fe')]:
            target='Microsoft.Storage/storageAccounts/'+plan['code_account']+'/blobServices/default/containers/'+container
            resources.append(role(plan,name+'-'+container,target,definition,principal,[vm]))
        if driver:
            resources.append(role(plan,name+'-control',None,'b24988ac-6180-42a0-ab88-20f7382dd24c',principal,[vm]))
            target='Microsoft.Storage/storageAccounts/'+plan['data_account']+'/blobServices/default/containers/'+plan['input']['bucket']['bucket']
            resources.append(role(plan,name+'-input-reader',target,'2a2b9908-6ea1-4ae2-8e65-a410df84e7d1',principal,[vm]))
        resources.append(resource(plan,'Microsoft.DevTestLab/schedules','shutdown-computevm-'+name,'2018-09-15',
            {'status':'Enabled','taskType':'ComputeVmShutdownTask','dailyRecurrence':{'time':shutdown_time},'timeZoneId':'UTC',
             'targetResourceId':vm,'notificationSettings':{'status':'Disabled','timeInMinutes':0}},dependsOn=[vm]))
    return document(resources)

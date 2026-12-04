"""Freeze the approved regenerated data, allocations, prices and bounded Azure plan."""
from datetime import datetime,timezone
import copy
import hashlib
import json
from pathlib import Path
import shutil
import uuid

from evaluation.sql.parallel_azure_prices import one,vm
from evaluation.sql.parallel_ec2_vertical import profiles

ROOT=Path(__file__).resolve().parents[2]


def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def read(path):return json.loads(Path(path).read_text())
def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(json.dumps(value,indent=2)+'\n');tmp.replace(path)
def canonical(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def rates(folder,currency):
    folder=Path(folder)/currency
    source={n:read(folder/(n+'.json')) for n in ('Standard_D2s_v5','Standard_D16s_v5','Standard_D32s_v5','storage','ipv4','functions')}
    result={n:vm(source[n]['items'],n) for n in ('Standard_D2s_v5','Standard_D16s_v5','Standard_D32s_v5')}
    result['os_disk']=one(source['storage']['items'],lambda r:r['productName']=='Premium SSD Managed Disks' and r['meterName']=='P4 LRS Disk','1/Month')
    result['scratch_disk']=one(source['storage']['items'],lambda r:r['productName']=='Azure Premium SSD v2' and r['meterName']=='Premium LRS Provisioned Capacity','1 GiB/Hour')
    result['ipv4']=one(source['ipv4']['items'],lambda r:r['meterName']=='Standard IPv4 Static Public IP','1 Hour')
    result['blob_read']=one(source['storage']['items'],lambda r:r['productName']=='General Block Blob v2' and r['skuName']=='Hot LRS' and r['meterName']=='Hot Read Operations','10K')
    result['blob_write']=one(source['storage']['items'],lambda r:r['productName']=='General Block Blob v2' and r['skuName']=='Hot LRS' and r['meterName']=='Hot LRS Write Operations','10K')
    result['blob_list']=one(source['storage']['items'],lambda r:r['productName']=='General Block Blob v2' and r['skuName']=='Hot LRS' and r['meterName']=='LRS List and Create Container Operations','10K')
    result['blob_stored']=one(source['storage']['items'],lambda r:r['productName']=='General Block Blob v2' and r['skuName']=='Hot LRS' and r['meterName']=='Hot LRS Data Stored' and r.get('tierMinimumUnits',0)==0,'1 GB/Month')
    for key,meter,unit in [('function_compute','On Demand Execution Time','1 GB Second'),('function_requests','On Demand Total Executions','10')]:
        try:result[key]=one(source['functions']['items'],lambda r,meter=meter:'Flex' in (r['productName']+' '+r['skuName']) and r['meterName']==meter,unit)
        except ValueError:
            if currency!='CHF':raise
            # Non-USD retail responses round these tiny unit prices to zero.
            # Missing positive CHF prices are unknown, never free.
            result[key]=None
    if any(r is not None and r['currencyCode']!=currency for r in result.values()):raise ValueError('Price currency differs')
    return {'records':result,'sources':{name:sha(folder/(name+'.json')) for name in source},
            'vm_hourly':{n:result[n]['retailPrice']+result['ipv4']['retailPrice']+result['os_disk']['retailPrice']/720+30*result['scratch_disk']['retailPrice'] for n in ('Standard_D2s_v5','Standard_D16s_v5','Standard_D32s_v5')}}


def prepare(folder,root=ROOT):
    folder=Path(folder);root=Path(root);destination=folder/'plan.json'
    if destination.exists():raise ValueError('Plan already frozen; inspect it instead of overwriting')
    rebuilt=read(folder/'input/reconstruction.json');validation=read(folder/'input/validation-exact-counts-01.json')
    if rebuilt['state']!='complete' or validation.get('all_answers_valid') is not True:raise ValueError('Regenerated dataset is not validated')
    built=read(folder/'build-final/status.json')
    if built['state']!='complete' or sha(built['archive'])!=built['sha256']:raise ValueError('Frozen native archive differs')
    aws=read(root/'results/sql-parallel-aws-ec2-scale/plan.json')
    metadata=read(root/'configs/sql-postgresql-azure.json')['deployment']['azure']
    owner=uuid.uuid4().hex;group='sebs-parallel-'+owner[:12]
    selected_rates={currency:rates(folder/'planning-prices',currency) for currency in ('USD','CHF')}
    local=folder/'input/parquet';objects=[]
    for item in rebuilt['files']:
        source=Path(item['path']);target=local/item['table']/source.name
        if sha(source)!=item['sha256']:raise ValueError('Reconstructed file changed')
        target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(source,target)
        if sha(target)!=item['sha256']:raise ValueError('Persistent copy differs')
        objects.append({k:item[k] for k in ('table','key','bytes','sha256')}|{'local_path':str(target.resolve())})
    inputs=copy.deepcopy(aws['input']);inputs['bucket']['bucket']='sebs-benchmarks-'+owner[:12];inputs['access_mode']='azure'
    settings={'queries':['q6','q1','q12'],'workers':[1,2,4,8,16,32],'repetitions':3,'memory':4096,
              'threads':2,'duckdb-memory-mb':1536,'input-size':'large','profile':False,'access-mode':'azure','s3-accounting':False,'blob-accounting':False}
    # Conservative reservations use gross public rates, not presumed credit grants.
    reservations={}
    for currency,price in selected_rates.items():
        allocated=price['vm_hourly'];r=price['records']
        usd=selected_rates['USD']['records']
        usd_function_upper=1224*4*300*usd['function_compute']['retailPrice']+1224*usd['function_requests']['retailPrice']/10
        function_upper=(1224*4*300*r['function_compute']['retailPrice']+1224*r['function_requests']['retailPrice']/10
                        if r['function_compute'] is not None and r['function_requests'] is not None else usd_function_upper*1.25)
        vm_upper=33*allocated['Standard_D2s_v5']*1.5+(allocated['Standard_D16s_v5']+allocated['Standard_D32s_v5'])*1.5
        reservations[currency]={'function_attempt_upper':function_upper,'vm_90_minute_upper':vm_upper,
                                'storage_network_logs_contingency':15,'total_upper':function_upper+vm_upper+15,
                                'currency_scope':('Direct USD unit prices' if currency=='USD' else 'Published CHF VM/disk/IP prices; missing CHF Function quotes use a conservative planning allowance of 1.25 CHF per USD, not an invoice/FX rate')}
    if reservations['USD']['total_upper']>=80 or reservations['CHF']['total_upper']>=85:
        raise ValueError('Conservative reservation leaves inadequate headroom under the credit ceiling')
    plan={'schema_version':1,'owner':owner,'region':'swedencentral','subscription':metadata['credentials']['subscription_id'],
          'resource_group':group,'code_account':'sebspc'+owner[:18],'data_account':'sebspd'+owner[:18],
          'function_name':'sebs-parallel-'+owner[:12],'function_plan':'parallel-flex','vnet':'parallel-vnet','subnet':'workers',
          'zone':'1','driver_name':'parallel-driver','driver_ip':'10.78.0.4','node_port':8081,
          'image':'Canonical:ubuntu-24_04-lts:server:latest','vm_sizes':{'worker':'Standard_D2s_v5','vertical16':'Standard_D16s_v5','vertical32':'Standard_D32s_v5'},
          'os_disk':{'size_gib':32,'sku':'Premium_LRS'},'scratch_disk':{'size_gib':30,'sku':'PremiumV2_LRS','iops':3000,'mbps':125},
          'archive':built['archive'],'package_sha256':built['sha256'],'code_key':'packages/'+built['sha256']+'.zip',
          'input':inputs,'input_objects':objects,'input_identity':canonical(inputs),'expected':aws['expected'],'settings':settings,
          'profiles':{'worker':[{'name':'native-2-thread','container_cpus':2,'container_memory_mib':3008,'duckdb_memory_mb':1536,'threads':2}],
                      'vertical16':profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2},16),
                      'vertical32':profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2},32)},
          'regeneration':{'approved_by_user':True,'original_file_identities_match':rebuilt['all_original_object_identities_match'],
                          'original_identity_matches':rebuilt['matches'],'original_objects':46,'validation':sha(folder/'input/validation-exact-counts-01.json')},
          'prices':selected_rates,'reservations':reservations,'auto_shutdown_minutes':90,'function_timeout_s':300,
          'credit':{'currency':'CHF','balance':105.51,'expires_on':'2026-12-09','source':'User confirmation'},
          'spend_ceiling_usd':100,'target_spend_usd':20,'stop_before_utc':'2026-12-08T00:00:00+00:00',
          'function_concurrency_confirmed':False,'resource_count_limits':{'query_vms':34,'driver_vms':1,'function_apps':1,'storage_accounts':2},
          'differences':['Azure Function 4096 MB versus saved AWS 3008 MiB; DuckDB remains 2 threads/1536 MB',
                         'Regenerated, validated SF10 values; Parquet object bytes differ from historical AWS input',
                         'Blob/azure extension and HTTPTrigger replace S3/httpfs and Lambda SDK',
                         'Separate 30-GiB Premium SSD v2 query scratch matches nominal gp3 IOPS/throughput; Azure also needs a 32-GiB OS disk',
                         'Region, physical CPU, VM storage controller, service cold starts and billing are provider-specific']}
    save(destination,plan)
    print('Frozen Azure study plan:',destination)
    print('Conservative reservations:',{c:round(r['total_upper'],2) for c,r in reservations.items()})
    print('Regenerated input copied persistently; no billable resources created.')
    return plan

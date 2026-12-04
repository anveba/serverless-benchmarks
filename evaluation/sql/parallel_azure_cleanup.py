"""Remove only the owned Azure study group after preserving complete evidence."""
import argparse,json
from datetime import datetime,timezone
from pathlib import Path
from evaluation.sql.parallel_azure_control import credentials,owned
from evaluation.sql.parallel_azure_plan import save
from evaluation.sql.parallel_azure_safety import scope
from sebs.azure.control import AzureControl


def verify(cli,plan,folder):
 exists=cli.run(['group','exists','--name',plan['resource_group']])
 tagged=cli.run(['resource','list','--tag','sebs.parallel.owner='+plan['owner']])
 result={'checked_at':datetime.now(timezone.utc).isoformat(),'subscription':plan['subscription'],'resource_group':plan['resource_group'],
  'group_exists':exists,'remaining_owned_tag_resources':[{k:r.get(k) for k in ('id','name','type','resourceGroup')} for r in tagged],
  'all_checked_experiment_resources_removed':exists is False and not tagged,'scope':'Owned resource group and subscription resources carrying the unique study owner tag; read-only verification'}
 save(folder/'cleanup-verification.json',result)
 print('All checked experiment resources removed:',result['all_checked_experiment_resources_removed'])
 return result


def remove(cli,plan,folder):
 receipt=folder/'cleanup-submission.json'
 if receipt.exists():raise ValueError('Deletion already recorded; verify completion instead of resubmitting')
 report=json.loads((folder/'reports/complete-cost-report.json').read_text())
 if len(report['rows'])!=69 or sum(r['observations'] for r in report['rows'])!=207:raise ValueError('Preserve the complete primary/cost comparison first')
 status=json.loads((folder/'jobs/functions-costs-32-01/collected/driver-status.json').read_text())
 costs=json.loads((folder/'latest-function-costs.json').read_text())
 if status['state']!='complete' or costs['all_aligned'] is not True:raise ValueError('Complete and collect native billing first')
 owned(cli,plan)
 resources=cli.run(['resource','list','--resource-group',plan['resource_group']])
 if any(not r['id'].lower().startswith(scope(plan).lower()+'/providers/') for r in resources):raise ValueError('Unexpected cleanup scope')
 save(folder/'cleanup-inventory.json',{'scope':scope(plan),'owner':plan['owner'],'resources':[{k:r.get(k) for k in ('id','name','type','location','tags')} for r in resources]})
 save(receipt,{'state':'submitting','resource_group':plan['resource_group'],'owner':plan['owner'],'submitted_at':datetime.now(timezone.utc).isoformat(),
  'preserved_primary_observations':207,'preserved_configurations':69,'data_loss_scope':'Delete only owned cloud VMs, disks, public IPs, network, Function hosting, private cloud staging/report storage and telemetry; local results retained'})
 cli.run(['group','delete','--name',plan['resource_group'],'--yes','--no-wait'],json_output=False)
 save(receipt,dict(json.loads(receipt.read_text()),state='deletion_requested'))
 print('Owned group deletion requested; verify before declaring cleanup complete.')


def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('command',choices=('remove','verify'))
 a.add_argument('--state-dir',type=Path,required=True);a.add_argument('--credentials-file',type=Path,required=True);x=a.parse_args();credentials(x.credentials_file)
 plan=json.loads((x.state_dir/'plan.json').read_text())
 with AzureControl(plan['subscription']) as c:(remove if x.command=='remove' else verify)(c,plan,x.state_dir)
if __name__=='__main__':main()

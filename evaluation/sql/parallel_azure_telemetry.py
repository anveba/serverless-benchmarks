"""Standard SeBS platform telemetry, with a bounded Log Analytics daily cap."""
import argparse
import json
from pathlib import Path
from evaluation.sql.parallel_azure_control import credentials,owned,deploy
from evaluation.sql.parallel_azure_templates import resource,resource_id,document
from evaluation.sql.parallel_azure_safety import scope
from evaluation.sql.parallel_azure_plan import save
from sebs.azure.control import AzureControl


def setup(cli,plan,folder):
    owned(cli,plan)
    workspace='parallel-logs'
    workspace_id=resource_id('Microsoft.OperationalInsights/workspaces',workspace)
    names=[plan['function_name'],'sebs-capacity-'+plan['owner'][:12]]
    resources=[resource(plan,'Microsoft.OperationalInsights/workspaces',workspace,'2023-09-01',
        {'sku':{'name':'PerGB2018'},'retentionInDays':30,'workspaceCapping':{'dailyQuotaGb':1}})]
    for name in names:
        resources.append(resource(plan,'Microsoft.Insights/components',name,'2020-02-02',
            {'Application_Type':'web','WorkspaceResourceId':workspace_id},kind='web',dependsOn=[workspace_id]))
    deploy(cli,plan,folder,'parallel-telemetry',document(resources))
    for name in names:
        component=cli.run(['rest','--method','get','--uri',scope(plan)+'/providers/Microsoft.Insights/components/'+name+'?api-version=2020-02-02'])
        connection=component['properties']['ConnectionString'];cli.secrets.append(connection)
        app=scope(plan)+'/providers/Microsoft.Web/sites/'+name
        current=cli.document(['rest','--method','post','--uri',app+'/config/appsettings/list?api-version=2024-04-01'],{})['properties']
        for value in current.values():
            if value:cli.secrets.append(value)
        current.update(APPLICATIONINSIGHTS_CONNECTION_STRING=connection,
            AzureFunctionsJobHost__logging__applicationInsights__samplingSettings__isEnabled='false')
        cli.document(['rest','--method','put','--uri',app+'/config/appsettings?api-version=2024-04-01'],{'properties':current})
        print('Standard platform telemetry configured:',name)
    save(folder/'telemetry.json',{'workspace':scope(plan)+'/providers/Microsoft.OperationalInsights/workspaces/'+workspace,
        'components':names,'daily_cap_gb':1,'sampling_enabled':False,'scope':'Standard runtime diagnostics/provider durations; native billing remains separate','benchmark_queries':0})


def errors(cli,plan,folder):
    owned(cli,plan)
    name='sebs-capacity-'+plan['owner'][:12]
    query="union isfuzzy=true (exceptions | project timestamp, problem=type, detail=outerMessage), (traces | where severityLevel >= 2 | project timestamp, problem='trace', detail=message) | where timestamp > ago(2h) | top 20 by timestamp desc"
    # Keys are never supplied to the analytics command; deployment RBAC is used.
    response=cli.run(['monitor','app-insights','query','--app',scope(plan)+'/providers/Microsoft.Insights/components/'+name,
        '--analytics-query',query])
    import re
    text=cli.redact(json.dumps(response))
    text=re.sub(r'(?i)(sig|AccountKey|InstrumentationKey)=([^;&\\"\s]+)',r'\1=[REDACTED]',text)
    safe=json.loads(text);save(folder/'capacity-runtime-errors.json',safe)
    print(json.dumps(safe)[:14000])


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('command',choices=('setup','errors'))
    parser.add_argument('--state-dir',type=Path,required=True);parser.add_argument('--credentials-file',type=Path,required=True)
    args=parser.parse_args();credentials(args.credentials_file);plan=json.loads((args.state_dir/'plan.json').read_text())
    with AzureControl(plan['subscription']) as cli:(setup if args.command=='setup' else errors)(cli,plan,args.state_dir)


if __name__=='__main__':main()

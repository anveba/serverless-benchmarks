"""Archive evidence, delete exact owned SQL resources, and verify removal."""
from datetime import datetime,timezone
import fcntl
import hashlib
import json
from pathlib import Path
import shutil
import time

from evaluation.sql.parallel_ec2 import read,save
from evaluation.sql.parallel_ec2_cluster import canonical_sha
from evaluation.sql.parallel_ec2_cluster_s3 import control_read
from evaluation.sql.parallel_cleanup import manifest,clients,owned_stacks,instance_inventory,local_evidence
from evaluation.sql.postgres_cleanup import find_group,archive_and_delete


def absent(error,codes):
    return (getattr(error,'response',None) or {}).get('Error',{}).get('Code') in codes


def bucket_exists(s3,bucket,account):
    try:control_read(lambda:s3.head_bucket(Bucket=bucket,ExpectedBucketOwner=account));return True
    except Exception as error:
        if absent(error,('NoSuchBucket','404','NotFound')):return False
        raise


def bucket_objects(s3,bucket,account):
    rows=[]
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket,ExpectedBucketOwner=account):
        rows.extend({**r,'delete_marker':False} for r in page.get('Versions',[]))
        rows.extend({**r,'delete_marker':True} for r in page.get('DeleteMarkers',[]))
    return rows


def validate_native_keys(rows,uploads):
    if any(not row['Key'].startswith('710.sql-query-') for row in rows+uploads):
        raise ValueError('Native bucket contains keys outside this SQL benchmark; preserve it for inspection')


def archive_reports(s3,data,output):
    folder=Path(output)/'cloud-reports';marker=folder/'archive-complete.json'
    if marker.exists():
        report=read(marker)
        for item in report['files']:
            path=folder/item['local_name']
            if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest()!=item['sha256']:
                raise ValueError('Local cloud-report archive changed')
        print('Cloud report archive verified:',len(report['files']),'files.',flush=True);return report
    if not bucket_exists(s3,data['artifact_bucket'],data['account']):
        report={'bucket_absent':True,'files':[]};save(marker,report);return report
    tags=control_read(lambda:s3.get_bucket_tagging(Bucket=data['artifact_bucket'],ExpectedBucketOwner=data['account']))['TagSet']
    root=next(s for s in data['stacks'] if s['delete_priority']==3)
    if {t['Key']:t['Value'] for t in tags}.get('sebs.diagnostic.owner')!=root['owner']:
        raise ValueError('Artifact bucket ownership tag differs')
    objects=bucket_objects(s3,data['artifact_bucket'],data['account'])
    selected=[r for r in objects if r.get('IsLatest') and not r['delete_marker'] and r['Key'].startswith('reports/')]
    folder.mkdir(parents=True,exist_ok=True)
    total=sum(r.get('Size',0) for r in selected)
    if shutil.disk_usage(folder).free<total+50*1024*1024:raise ValueError('Insufficient local disk for cloud report archive')
    files=[]
    for index,item in enumerate(selected):
        key=item['Key'];relative=Path(key)
        if relative.is_absolute() or '..' in relative.parts:raise ValueError('Unsafe archive object path')
        path=folder/relative;path.parent.mkdir(parents=True,exist_ok=True)
        args={'Bucket':data['artifact_bucket'],'Key':key,'ExpectedBucketOwner':data['account']}
        if item.get('VersionId') is not None:args['VersionId']=item['VersionId']
        body=control_read(lambda:s3.get_object(**args)['Body'].read())
        if len(body)!=item['Size']:raise ValueError('Archived object length differs')
        tmp=path.with_suffix(path.suffix+'.part');tmp.write_bytes(body);tmp.replace(path)
        files.append({'key':key,'version_id':item.get('VersionId'),'local_name':str(relative),'bytes':len(body),'sha256':hashlib.sha256(body).hexdigest()})
        if (index+1)%100==0:print('Archived cloud reports:',index+1,'/',len(selected),flush=True)
    report={'bucket':data['artifact_bucket'],'files':files,'bytes':total,
            'scope':'Latest cloud measurement reports; generated Parquet inputs and intermediate objects are deleted separately'}
    save(marker,report);print('Cloud reports archived:',len(files),'files;',total,'bytes.',flush=True)
    return report


def archive_billing(logs,name,folder):
    folder=Path(folder);marker=folder/'archive-complete.json';path=folder/'billing-reports.json'
    if marker.exists():
        if hashlib.sha256(path.read_bytes()).hexdigest()!=read(marker)['sha256']:raise ValueError('Billing archive changed')
        return
    group=find_group(logs,name);events={}
    if group is not None:
        for page in logs.get_paginator('filter_log_events').paginate(logGroupName=name,filterPattern='"REPORT RequestId:"'):
            for event in page.get('events',[]):
                if event['message'].lstrip().startswith('REPORT RequestId:'):events[event['eventId']]=event
    save(path,{'log_group':name,'identity':group,'events':sorted(events.values(),key=lambda e:(e['timestamp'],e['eventId']))})
    save(marker,{'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'reports':len(events)})
    print('Native billing lines archived:',name,len(events),flush=True)


def empty_bucket(s3,bucket,account,output,native=False):
    if not bucket_exists(s3,bucket,account):return
    objects=bucket_objects(s3,bucket,account);uploads=[]
    for page in s3.get_paginator('list_multipart_uploads').paginate(Bucket=bucket,ExpectedBucketOwner=account):
        uploads.extend(page.get('Uploads',[]))
    if native:validate_native_keys(objects,uploads)
    save(Path(output)/'bucket-inventories'/(bucket+'.json'),{'objects':objects,'multipart_uploads':uploads})
    for item in uploads:
        s3.abort_multipart_upload(Bucket=bucket,Key=item['Key'],UploadId=item['UploadId'],ExpectedBucketOwner=account)
    for offset in range(0,len(objects),1000):
        batch=[{'Key':r['Key'],**({'VersionId':r['VersionId']} if r.get('VersionId') is not None else {})} for r in objects[offset:offset+1000]]
        result=s3.delete_objects(Bucket=bucket,ExpectedBucketOwner=account,Delete={'Objects':batch,'Quiet':True})
        if result.get('Errors'):raise RuntimeError('Some owned bucket objects could not be deleted; inspect before continuing')
    if bucket_objects(s3,bucket,account):raise RuntimeError('Owned bucket still has object versions')
    print('Emptied owned bucket:',bucket,'objects/versions:',len(objects),'aborted uploads:',len(uploads),flush=True)


def delete_native(data,client,output):
    lam,s3,logs=[client(n) for n in ('lambda','s3','logs')]
    prefix='sebs_dbd40c54_'
    for page in lam.get_paginator('list_functions').paginate():
        if any(f['FunctionName'].startswith(prefix) and f['FunctionName']!=data['native_function'] for f in page['Functions']):
            raise ValueError('Another function shares the native deployment; preserve its bucket')
    try:
        function=control_read(lambda:lam.get_function_configuration(FunctionName=data['native_function']))
        expected=read(Path('results/sql-parallel-aws-ec2-cluster/plan.json'))['lambda_code_sha256']
        if (function['CodeSha256']!=expected or function['Role']!=data['shared_native_role']
                or not function['FunctionArn'].startswith('arn:aws:lambda:'+data['region']+':'+data['account']+':function:')):
            raise ValueError('Native function identity/package differs')
        save(Path(output)/'native-function.json',{k:function[k] for k in ('FunctionArn','Role','CodeSha256','MemorySize','Runtime')})
        lam.delete_function(FunctionName=data['native_function']);print('Native benchmark Lambda deleted.',flush=True)
    except Exception as error:
        if not absent(error,('ResourceNotFoundException',)):raise
    archive_and_delete(logs,lam,data['native_function'],Path(output)/'native-log-cleanup')
    empty_bucket(s3,data['native_bucket'],data['account'],output,native=True)
    if bucket_exists(s3,data['native_bucket'],data['account']):
        s3.delete_bucket(Bucket=data['native_bucket'],ExpectedBucketOwner=data['account']);print('Native benchmark bucket deleted.',flush=True)


def record_inventory(output,data,client):
    path=Path(output)/'cleanup-inventory.json'
    instances=instance_inventory(data,client('ec2'));volumes=[];interfaces=[]
    if any(i['State']['Name'] not in ('stopped','terminated') for i in instances.values()):
        raise ValueError('Stop all owned compute before destructive cleanup')
    if path.exists():return read(path)
    for item in instances.values():
        if item['State']['Name']=='terminated':continue
        mappings=item.get('BlockDeviceMappings',[])
        if len(mappings)!=1 or mappings[0]['DeviceName']!=item['RootDeviceName']:
            raise ValueError('Unexpected attached disks; preserve them for ownership inspection')
        volumes.append({'volume_id':mappings[0]['Ebs']['VolumeId'],'instance_id':item['InstanceId']})
        if len(item.get('NetworkInterfaces',[]))!=1:raise ValueError('Unexpected attached network interfaces')
        interfaces.extend({'interface_id':n['NetworkInterfaceId'],'instance_id':item['InstanceId']} for n in item['NetworkInterfaces'])
    resources=[]
    for stack in owned_stacks(data,client):
        if stack['state']=='absent':continue
        for page in client('cloudformation').get_paginator('list_stack_resources').paginate(StackName=stack['stack_id']):
            resources.extend({**r,'stack_id':stack['stack_id']} for r in page['StackResourceSummaries'])
    inventory={'instances':instances,'root_volumes':volumes,'network_interfaces':interfaces,'stack_resources':resources}
    save(path,inventory);return inventory


def delete_group(data,client,output,priority):
    selected=[s for s in owned_stacks(data,client) if s['delete_priority']==priority]
    cf=client('cloudformation')
    for stack in selected:
        if stack['state'] in ('absent','DELETE_COMPLETE','DELETE_IN_PROGRESS'):continue
        if stack['state'].endswith('_IN_PROGRESS'):raise ValueError('Unrelated stack operation in progress')
        token=hashlib.sha256(stack['stack_id'].encode()).hexdigest()[:32]+'-cleanup'
        save(Path(output)/'stack-deletions'/(token+'.json'),{'stack_id':stack['stack_id'],'state':'submitting'})
        cf.delete_stack(StackName=stack['stack_id'],ClientRequestToken=token)
        print('Stack deletion requested:',stack['stack_id'].split('/')[1],flush=True)
    deadline=time.monotonic()+1200
    while True:
        current=[s for s in owned_stacks(data,client) if s['delete_priority']==priority]
        save(Path(output)/'deletion-progress.json',{'priority':priority,'stacks':current})
        failed=[s for s in current if s['state']=='DELETE_FAILED']
        if failed:
            events=[]
            for stack in failed:
                for page in cf.get_paginator('describe_stack_events').paginate(StackName=stack['stack_id']):
                    events.extend(e for e in page['StackEvents'] if e['ResourceStatus']=='DELETE_FAILED')
            save(Path(output)/'delete-failures.json',events)
            raise RuntimeError('CloudFormation deletion failed; inspect delete-failures.json; retained compute was stopped')
        if all(s['state'] in ('absent','DELETE_COMPLETE') for s in current):break
        if time.monotonic()>deadline:raise TimeoutError('Deletion still pending; rerun cleanup to continue watching')
        time.sleep(5)
    print('Deletion stage',priority,'complete.',flush=True)


def remove_manual_policy(data,client):
    receipt=data['manual_policy'];iam=client('iam')
    if receipt['role_name']!=data['foundation_resources']['EC2Role'] or not receipt['policy_name'].startswith('ParallelSF10-'):
        raise ValueError('Manual policy ownership differs')
    try:policy=control_read(lambda:iam.get_role_policy(RoleName=receipt['role_name'],PolicyName=receipt['policy_name']))['PolicyDocument']
    except Exception as error:
        if absent(error,('NoSuchEntity','NoSuchEntityException')):return
        raise
    if isinstance(policy,str):
        from urllib.parse import unquote
        policy=json.loads(unquote(policy))
    if canonical_sha(policy)!=canonical_sha(receipt['policy_document']):raise ValueError('Manual IAM grant changed; inspect before removal')
    iam.delete_role_policy(RoleName=receipt['role_name'],PolicyName=receipt['policy_name'])
    print('Evaluation-specific manual IAM grant removed.',flush=True)


def remove_orphans(data,client,inventory):
    ec2=client('ec2')
    for row in inventory['root_volumes']:
        try:volume=control_read(lambda:ec2.describe_volumes(VolumeIds=[row['volume_id']]))['Volumes'][0]
        except Exception as error:
            if absent(error,('InvalidVolume.NotFound',)):continue
            raise
        if volume['Attachments'] or volume['State']!='available':raise ValueError('Owned root disk remains attached/in use')
        ec2.delete_volume(VolumeId=row['volume_id']);print('Removed retained owned root disk:',row['volume_id'],flush=True)
    for row in inventory['network_interfaces']:
        try:interface=control_read(lambda:ec2.describe_network_interfaces(NetworkInterfaceIds=[row['interface_id']]))['NetworkInterfaces'][0]
        except Exception as error:
            if absent(error,('InvalidNetworkInterfaceID.NotFound',)):continue
            raise
        if interface.get('Attachment') or interface['Status']!='available':raise ValueError('Owned interface remains in use')
        ec2.delete_network_interface(NetworkInterfaceId=row['interface_id'])


def remove(output,apply=False,session=None):
    output=Path(output);data=read(output/'manifest.json')
    if canonical_sha(data)!=canonical_sha(manifest()):raise ValueError('Cleanup manifest/source evidence changed')
    client=clients(data,session)
    with (output/'.cleanup-lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if not apply:
            print('Owned cleanup:',len(data['stacks']),'stacks, 35 VMs, 2 buckets, 2 Lambda functions and their owned support resources.')
            print('Add --apply to archive reports and remove them. Local results and shared SeBS role/default VPC are retained.');return
        inventory=record_inventory(output,data,client)
        archive_reports(client('s3'),data,output)
        for function in (data['native_function'],data['diagnostic_function']):
            archive_billing(client('logs'),'/aws/lambda/'+function,output/'billing-archives'/function)
        delete_native(data,client,output)
        for priority in (0,1,2):delete_group(data,client,output,priority)
        remove_manual_policy(data,client)
        empty_bucket(client('s3'),data['artifact_bucket'],data['account'],output)
        delete_group(data,client,output,3)
        remove_orphans(data,client,inventory)
        save(output/'removal-finished.json',{'finished_at':datetime.now(timezone.utc).isoformat(),
            'scope':'All owned deletion stages finished; final read-only verification is required','local_results_preserved':True})
        print('All deletion stages finished. Verifying exact resources independently...',flush=True)
        report=verify(output,session)
        if not report['all_checked_experiment_resources_removed']:
            raise RuntimeError('Some cleanup checks remain unresolved; inspect verification.json')

def verify(output,session=None):
    output=Path(output);data=read(output/'manifest.json');inventory=read(output/'cleanup-inventory.json')
    client=clients(data,session);findings={}
    def check(name,operation,missing,state=lambda result:'present'):
        try:findings[name]=state(control_read(operation))
        except Exception as error:
            code=(getattr(error,'response',None) or {}).get('Error',{}).get('Code')
            findings[name]='absent' if code in missing else 'ERROR:'+str(code or type(error).__name__)
    stacks=owned_stacks(data,client)
    for item in stacks:
        findings['stack:'+item['stack_id'].split('/')[1]]='absent' if item['state'] in ('absent','DELETE_COMPLETE') else item['state']
    ec2=client('ec2');instances=instance_inventory(data,ec2)
    for instance in data['instances']:
        findings['instance:'+instance]='absent' if instance not in instances or instances[instance]['State']['Name']=='terminated' else instances[instance]['State']['Name']
    for row in inventory['root_volumes']:
        check('volume:'+row['volume_id'],lambda row=row:ec2.describe_volumes(VolumeIds=[row['volume_id']]),('InvalidVolume.NotFound',))
    for row in inventory['network_interfaces']:
        check('interface:'+row['interface_id'],lambda row=row:ec2.describe_network_interfaces(NetworkInterfaceIds=[row['interface_id']]),('InvalidNetworkInterfaceID.NotFound',))
    for stack in data['stacks']:
        response=control_read(lambda stack=stack:ec2.describe_instances(Filters=[
            {'Name':'tag:aws:cloudformation:stack-id','Values':[stack['stack_id']]},
            {'Name':'instance-state-name','Values':['pending','running','stopping','stopped','shutting-down']}]))
        extra=[i['InstanceId'] for r in response['Reservations'] for i in r['Instances']]
        findings['tagged-compute:'+stack['stack_id'].split('/')[1]]='absent' if not extra else 'present:'+','.join(extra)
    volume_ids=[r['volume_id'] for r in inventory['root_volumes']]
    if volume_ids:
        snapshots=[]
        for page in ec2.get_paginator('describe_snapshots').paginate(OwnerIds=[data['account']],Filters=[{'Name':'volume-id','Values':volume_ids}]):
            snapshots.extend(r['SnapshotId'] for r in page['Snapshots'])
        findings['snapshots-of-owned-disks']='absent' if not snapshots else 'present:'+','.join(snapshots)
    addresses=control_read(lambda:ec2.describe_addresses())['Addresses']
    owned_addresses=[r for r in addresses if r.get('InstanceId') in data['instances'] or
                     r.get('NetworkInterfaceId') in {n['interface_id'] for n in inventory['network_interfaces']}]
    findings['addresses-associated-with-owned-compute']='absent' if not owned_addresses else 'present'
    for function in (data['native_function'],data['diagnostic_function']):
        check('lambda:'+function,lambda function=function:client('lambda').get_function_configuration(FunctionName=function),('ResourceNotFoundException',))
        findings['logs:'+function]='absent' if find_group(client('logs'),'/aws/lambda/'+function) is None else 'present'
    remaining=[]
    for page in client('lambda').get_paginator('list_functions').paginate():
        remaining.extend(r['FunctionName'] for r in page['Functions'] if r['FunctionName'].startswith('sebs_dbd40c54_'))
    findings['native-deployment-functions']='absent' if not remaining else 'present:'+','.join(remaining)
    for bucket in (data['native_bucket'],data['artifact_bucket']):
        findings['bucket:'+bucket]='present' if bucket_exists(client('s3'),bucket,data['account']) else 'absent'
    resources=data['foundation_resources']
    check('secret:'+resources['ServiceSecret'],lambda:client('secretsmanager').describe_secret(SecretId=resources['ServiceSecret']),('ResourceNotFoundException',))
    for key in ('ServerGroup','DriverGroup'):
        check('security-group:'+resources[key],lambda key=key:ec2.describe_security_groups(GroupIds=[resources[key]]),('InvalidGroup.NotFound',))
    for key in ('EC2Role','LambdaRole'):
        check('iam-role:'+resources[key],lambda key=key:client('iam').get_role(RoleName=resources[key]),('NoSuchEntity','NoSuchEntityException'))
    check('instance-profile:'+resources['Profile'],lambda:client('iam').get_instance_profile(InstanceProfileName=resources['Profile']),('NoSuchEntity','NoSuchEntityException'))
    for row in inventory['stack_resources']:
        identifier=row.get('PhysicalResourceId')
        if not identifier:continue
        if row['ResourceType']=='AWS::EC2::SecurityGroupIngress' and identifier.startswith('sgr-'):
            check('ingress:'+identifier,lambda identifier=identifier:ec2.describe_security_group_rules(SecurityGroupRuleIds=[identifier]),
                  ('InvalidSecurityGroupRuleId.NotFound',))
    # Check preserved research evidence after the destructive operations too.
    evidence=local_evidence(data['local_evidence']['report'])
    archive_reports(client('s3'),data,output)
    report={'checked_at':datetime.now(timezone.utc).isoformat(),'findings':findings,
            'all_checked_experiment_resources_removed':all(value=='absent' for value in findings.values()),
            'local_evidence':evidence,
            'retained_shared_resources':[data['shared_native_role'],'Existing default VPC/subnets/routes and AWS-managed policies'],
            'scope':'Exact evaluation resources plus stack-tagged compute and snapshots of captured owned root disks; not an account-wide deletion'}
    save(output/'verification.json',report)
    for key,value in findings.items():
        if value!='absent':print('REMAINING:',key,value,flush=True)
    print('All checked experiment resources removed:',report['all_checked_experiment_resources_removed'])
    print('Local results and cloud-report archive preserved. Shared SeBS role/default network retained.')
    print('Saved:',output/'verification.json')
    return report

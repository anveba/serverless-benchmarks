"""Offline preflight ownership/package/input checks; mocked read-only AWS APIs."""
import base64
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from evaluation.sql.parallel_ec2 import preflight


class ParallelEC2Tests(unittest.TestCase):
    def fixture(self, directory):
        root = Path(directory)
        def save(path, value):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(value))
        foundation, run, cache, state = [root / name for name in ['foundation', 'run', 'cache', 'state']]
        save(foundation / 'deployment-plan.json', {'account': 'account', 'region': 'us-east-1',
             'stack_name': 'owned', 'owner': 'owner', 'bucket': 'old-bucket'})
        save(foundation / 'deployment-artifact.json', {'image': 'image@sha256:123'})
        save(run / 'status.json', {'state': 'complete', 'completed': 1, 'total': 1})
        save(run / 'trace.json', {'input': {'bucket': {'bucket': 'new-bucket'},
            'tables': {'lineitem': ['input/file']}, 'scale_factor': 10, 'access_mode': 'httpfs'},
            'settings': {'memory': 3008, 'threads': 2, 'duckdb-memory-mb': 1536, 'profile': False}})
        save(run / 'invocations.json', {'config': {'experiments': {'architecture': 'x64'},
             'deployment': {'name': 'aws', 'region': 'us-east-1'}}, '_invocations': {'function': {}}})
        archive = cache / '710.sql-query/aws/python/code_package/default/3.12/x64/710.sql-query.zip'
        archive.parent.mkdir(parents=True)
        archive.write_bytes(b'fixture package')
        names = ['sts', 'cloudformation', 'ec2', 'iam', 'ssm', 'lambda', 's3']
        clients = {name: Mock() for name in names}
        session = SimpleNamespace(client=lambda name, **kw: clients[name])
        clients['sts'].get_caller_identity.return_value = {'Account': 'account'}
        clients['cloudformation'].describe_stacks.return_value = {'Stacks': [{
            'StackId': 'stack', 'StackStatus': 'UPDATE_COMPLETE',
            'Tags': [{'Key': 'sebs.diagnostic.owner', 'Value': 'owner'}],
            'Outputs': [{'OutputKey': name + 'Id', 'OutputValue': name.lower()} for name in ['Server', 'Driver']]}]}
        clients['cloudformation'].get_paginator.return_value.paginate.return_value = [{
            'StackResourceSummaries': [{'LogicalResourceId': name, 'PhysicalResourceId': name.lower()}
                                     for name in ['Server', 'Driver', 'EC2Role', 'ServerGroup', 'DriverGroup']]}]
        clients['ec2'].describe_instances.return_value = {'Reservations': [{'Instances': [{
            'InstanceId': name, 'State': {'Name': 'running'}, 'Architecture': 'x86_64',
            'InstanceType': 'm7i-flex.large', 'IamInstanceProfile': {'Arn': 'arn/profile'},
            'PrivateIpAddress': '10.0.0.1'} for name in ['server', 'driver']]}]}
        clients['ec2'].describe_instance_types.return_value = {'InstanceTypes': [{
            'InstanceType': 'm7i-flex.large', 'VCpuInfo': {'DefaultVCpus': 2},
            'MemoryInfo': {'SizeInMiB': 8192}}]}
        clients['iam'].get_instance_profile.return_value = {'InstanceProfile': {'Roles': [{'RoleName': 'ec2role'}]}}
        clients['ssm'].describe_instance_information.return_value = {'InstanceInformationList': [
            {'InstanceId': name, 'PingStatus': 'Online'} for name in ['server', 'driver']]}
        clients['lambda'].get_function_configuration.return_value = {
            'State': 'Active', 'LastUpdateStatus': 'Successful', 'Runtime': 'python3.12',
            'Architectures': ['x86_64'], 'MemorySize': 3008,
            'CodeSha256': base64.b64encode(hashlib.sha256(archive.read_bytes()).digest()).decode()}
        clients['s3'].head_object.return_value = {'ContentLength': 123, 'ETag': 'etag'}
        return foundation, cache, [run], state, session, clients

    def test_preflight_records_owned_resources_and_frozen_package_without_mutations(self):
        with tempfile.TemporaryDirectory() as folder:
            foundation, cache, runs, state, session, clients = self.fixture(folder)
            result = preflight(foundation, cache, runs, state, session)
            self.assertEqual(result['input_objects'][0]['etag'], 'etag')
            self.assertEqual(result['planned_service']['threads'], 2)
            self.assertEqual(result['planned_service']['container_memory_mib'], 3008)
            self.assertTrue((state / 'preflight.json').exists())
            for name, client in clients.items():
                for call in client.mock_calls:
                    operation = call[0].split('.')[0]
                    self.assertTrue(operation.startswith(('get_', 'describe_', 'head_')), (name, operation))

    def test_wrong_account_owner_package_and_offline_vm_stop_before_measurement(self):
        for fault in ['account', 'owner', 'package', 'ssm']:
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as folder:
                foundation, cache, runs, state, session, clients = self.fixture(folder)
                if fault == 'account':
                    clients['sts'].get_caller_identity.return_value = {'Account': 'different'}
                elif fault == 'owner':
                    clients['cloudformation'].describe_stacks.return_value['Stacks'][0]['Tags'] = []
                elif fault == 'package':
                    clients['lambda'].get_function_configuration.return_value['CodeSha256'] = 'different'
                else:
                    clients['ssm'].describe_instance_information.return_value['InstanceInformationList'] = []
                with self.assertRaises(ValueError):
                    preflight(foundation, cache, runs, state, session)
                self.assertFalse((state / 'preflight.json').exists())


if __name__ == '__main__':
    unittest.main()

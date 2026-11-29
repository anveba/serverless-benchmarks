"""Control read failures recover receipts without repeating submitted query tasks."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
from botocore.exceptions import ConnectionClosedError, ClientError
from evaluation.sql import parallel_ec2_cluster_s3 as module


class RecoveryTests(unittest.TestCase):
    def fixture(self,root,submission='submitted',status='Success'):
        node={'instance_id':'i-1','worker':1}
        request={'root':'/owned','config_sha256':'sha','task':None,'bucket':'owned',
                 'receipt_key':'reports/task','task_id':'run-task','worker':1}
        path=root/'commands/task';path.mkdir(parents=True)
        module.save(path/'request.json',request)
        module.save(path/'submission.json',{'state':submission,'command_id':'original','instance_id':'i-1'})
        if status:module.save(path/'control-status.json',{'Status':status})
        receipt={'state':'complete','task_id':'run-task','worker':1}
        return node,request,path,receipt

    def test_saved_success_recovers_one_missing_receipt_and_never_submits(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);node,request,path,receipt=self.fixture(root)
            ssm,s3=Mock(),Mock()
            s3.get_object.side_effect=[ConnectionClosedError(endpoint_url='https://fixture.invalid'),
                                      {'Body':io.BytesIO(json.dumps(receipt).encode())}]
            with patch.object(module.time,'sleep'):
                self.assertEqual(module.dispatch_task(root,'task',node,request,ssm,s3),receipt)
                self.assertEqual(module.dispatch_task(root,'task',node,request,ssm,s3),receipt)
            ssm.send_command.assert_not_called();ssm.get_command_invocation.assert_not_called()
            self.assertEqual(s3.get_object.call_count,2)

    def test_unknown_original_submission_cannot_be_repeated(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);node,request,path,receipt=self.fixture(root,submission='submitting')
            ssm,s3=Mock(),Mock()
            with self.assertRaisesRegex(RuntimeError,'Ambiguous'):
                module.dispatch_task(root,'task',node,request,ssm,s3)
            ssm.send_command.assert_not_called();s3.get_object.assert_not_called()

    def test_new_task_receipt_failure_does_not_create_a_second_execution(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);node,request,path,receipt=self.fixture(root)
            import shutil
            shutil.rmtree(path)
            ssm,s3=Mock(),Mock()
            ssm.send_command.return_value={'Command':{'CommandId':'new-command'}}
            ssm.get_command_invocation.return_value={'Status':'Success'}
            s3.get_object.side_effect=ConnectionClosedError(endpoint_url='https://fixture.invalid')
            with patch.object(module.time,'sleep'):
                with self.assertRaises(ConnectionClosedError):module.dispatch_task(root,'task',node,request,ssm,s3)
            s3.get_object.side_effect=None;s3.get_object.return_value={'Body':io.BytesIO(json.dumps(receipt).encode())}
            self.assertEqual(module.dispatch_task(root,'task',node,request,ssm,s3),receipt)
            ssm.send_command.assert_called_once();ssm.get_command_invocation.assert_called_once()
            self.assertEqual(module.read(path/'submission.json')['command_id'],'new-command')

    def test_permanent_read_errors_and_changed_receipts_stop(self):
        operation=Mock(side_effect=ClientError({'Error':{'Code':'AccessDenied','Message':'denied'}},'GetObject'))
        with self.assertRaises(ClientError):module.control_read(operation)
        operation.assert_called_once()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);node,request,path,receipt=self.fixture(root)
            receipt['worker']=2;module.save(path/'receipt.json',receipt)
            ssm,s3=Mock(),Mock()
            with self.assertRaisesRegex(RuntimeError,'identity differs'):
                module.dispatch_task(root,'task',node,request,ssm,s3)
            ssm.send_command.assert_not_called();s3.get_object.assert_not_called()


if __name__=='__main__':unittest.main()

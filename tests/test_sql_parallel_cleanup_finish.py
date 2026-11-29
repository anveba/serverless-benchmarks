"""Offline destructive-cleanup checks; all cloud clients are mocked."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
from evaluation.sql import parallel_cleanup_finish as finish


class FinishTests(unittest.TestCase):
    def test_native_bucket_rejects_foreign_benchmark_before_mutation(self):
        s3=Mock()
        s3.get_paginator.return_value.paginate.return_value=[{}]
        with tempfile.TemporaryDirectory() as folder,patch.object(finish,'bucket_exists',return_value=True), \
             patch.object(finish,'bucket_objects',return_value=[{'Key':'other-benchmark/input'}]):
            with self.assertRaisesRegex(ValueError,'outside this SQL benchmark'):
                finish.empty_bucket(s3,'bucket','account',folder,native=True)
        s3.delete_objects.assert_not_called()
        s3.abort_multipart_upload.assert_not_called()

    def test_versioned_objects_and_multipart_are_removed_explicitly(self):
        s3=Mock();s3.delete_objects.return_value={}
        s3.get_paginator.return_value.paginate.return_value=[{'Uploads':[{'Key':'710.sql-query-intermediate','UploadId':'upload'}]}]
        rows=[{'Key':'710.sql-query-input','VersionId':'v1'},
              {'Key':'710.sql-query-input','VersionId':'delete-marker'}]
        with tempfile.TemporaryDirectory() as folder,contextlib.redirect_stdout(io.StringIO()), \
             patch.object(finish,'bucket_exists',return_value=True),patch.object(finish,'bucket_objects',side_effect=[rows,[]]):
            finish.empty_bucket(s3,'bucket','account',folder,native=True)
        s3.abort_multipart_upload.assert_called_once_with(Bucket='bucket',Key='710.sql-query-intermediate',UploadId='upload',ExpectedBucketOwner='account')
        self.assertEqual(s3.delete_objects.call_args.kwargs['Delete']['Objects'],rows)

    def test_changed_manual_iam_grant_is_preserved(self):
        iam=Mock();iam.get_role_policy.return_value={'PolicyDocument':{'Statement':[]}}
        data={'manual_policy':{'role_name':'role','policy_name':'ParallelSF10-owned','policy_document':{'Statement':[{'Action':'s3:GetObject'}]}},
              'foundation_resources':{'EC2Role':'role'}}
        with self.assertRaisesRegex(ValueError,'grant changed'):finish.remove_manual_policy(data,lambda _:iam)
        iam.delete_role_policy.assert_not_called()

    def test_archive_hash_mismatch_blocks_deletion(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'cloud-reports';root.mkdir();(root/'report.json').write_text('changed')
            (root/'archive-complete.json').write_text(json.dumps({'files':[{'local_name':'report.json','sha256':hashlib.sha256(b'original').hexdigest()}]}))
            with self.assertRaisesRegex(ValueError,'archive changed'):finish.archive_reports(Mock(),{},folder)

    def test_cleanup_orders_dependencies_and_requires_final_verification(self):
        data={'native_function':'native','diagnostic_function':'diag','artifact_bucket':'bucket','account':'account'}
        order=[]
        with tempfile.TemporaryDirectory() as folder,contextlib.redirect_stdout(io.StringIO()):
            (Path(folder)/'manifest.json').write_text(json.dumps(data))
            with contextlib.ExitStack() as stack:
                stack.enter_context(patch.object(finish,'manifest',return_value=data))
                stack.enter_context(patch.object(finish,'clients',return_value=lambda _:Mock()))
                stack.enter_context(patch.object(finish,'record_inventory',return_value={}))
                for name in ('archive_reports','archive_billing','delete_native','remove_manual_policy','empty_bucket','remove_orphans'):
                    stack.enter_context(patch.object(finish,name,side_effect=lambda *a,_name=name,**kw:order.append(_name)))
                stack.enter_context(patch.object(finish,'delete_group',side_effect=lambda *args:order.append(args[-1])))
                stack.enter_context(patch.object(finish,'verify',return_value={'all_checked_experiment_resources_removed':False}))
                with self.assertRaisesRegex(RuntimeError,'remain unresolved'):finish.remove(Path(folder),apply=True)
        self.assertEqual(order,['archive_reports','archive_billing','archive_billing','delete_native',0,1,2,'remove_manual_policy','empty_bucket',3,'remove_orphans'])


if __name__=='__main__':unittest.main()

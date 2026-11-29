"""Stop only exact owned compute; reject account/stack mismatches before mutation."""
import contextlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
from evaluation.sql import parallel_cleanup as host


class CleanupTests(unittest.TestCase):
    def test_foreign_instance_stack_tag_blocks_cleanup(self):
        data={'instances':{'i-owned':'stack-owned'}};ec2=Mock()
        ec2.describe_instances.return_value={'Reservations':[{'Instances':[{
            'InstanceId':'i-owned','State':{'Name':'running'},'Tags':[{'Key':'aws:cloudformation:stack-id','Value':'foreign'}]}]}]}
        with self.assertRaisesRegex(ValueError,'ownership differs'):host.instance_inventory(data,ec2)
        ec2.stop_instances.assert_not_called()

    def test_stop_filters_already_stopped_and_records_exact_ids(self):
        with tempfile.TemporaryDirectory() as folder,contextlib.redirect_stdout(io.StringIO()):
            root=Path(folder);ec2=Mock()
            data={'instances':{'i-running':'owned','i-stopped':'owned'},'local_evidence':{'verified_sources':79}}
            instances={'i-running':{'State':{'Name':'running'}},'i-stopped':{'State':{'Name':'stopped'}}}
            ec2.stop_instances.return_value={'StoppingInstances':[{'InstanceId':'i-running'}]}
            with patch.object(host,'manifest',return_value=data),patch.object(host,'clients',return_value=lambda name:ec2), \
                 patch.object(host,'owned_stacks',return_value=[]),patch.object(host,'instance_inventory',return_value=instances):
                host.stop_compute(root,apply=False);ec2.stop_instances.assert_not_called()
                host.stop_compute(root,apply=True)
            ec2.stop_instances.assert_called_once_with(InstanceIds=['i-running'])
            self.assertTrue((root/'manifest.json').exists())
            self.assertEqual(len(list(root.glob('*-stop-response.json'))),1)

    def test_changed_source_evidence_blocks_cleanup(self):
        import hashlib,json
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source=root/'source.json';source.write_text('{}')
            report={'rows':[{'diagnostic_s3_usd_per_query':0} for _ in range(72)],
                    'sources':[{'path':str(source),'sha256':hashlib.sha256(source.read_bytes()).hexdigest()}]}
            path=root/'report.json';path.write_text(json.dumps(report))
            self.assertEqual(host.local_evidence(path)['verified_sources'],1)
            source.write_text('changed')
            with self.assertRaisesRegex(ValueError,'evidence changed'):host.local_evidence(path)


if __name__=='__main__':unittest.main()

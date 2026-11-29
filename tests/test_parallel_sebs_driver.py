"""Offline native CLI supervisor checks; no Lambda invocation implementation."""
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock,patch

import boto3
from evaluation.sql import parallel_sebs_driver as host
from evaluation.sql import parallel_sebs_worker as worker


class NativeDriverTests(unittest.TestCase):
    def test_command_delegates_to_native_sebs_experiment(self):
        command=worker.native_command(Path('/native'),Path('/job'))
        self.assertEqual(command[:4],['/native/venv/bin/sebs','experiment','invoke','sql-parallel'])
        self.assertIn('--attachment',command)
        self.assertNotIn('--attachment-check-only',command)
        self.assertNotIn('--update-code',command)

    def test_launcher_compiles_and_duplicate_start_does_not_submit(self):
        compile('REQUEST={}\n'+host.NATIVE_LAUNCH,'native-launch','exec')
        with tempfile.TemporaryDirectory() as folder:
            directory=Path(folder);job=directory/'job';job.mkdir()
            client=Mock()
            with patch.object(host,'run_context',return_value=(directory,{},client,job)):
                host.start(directory,'run')
            client.assert_not_called()

    def test_supervisor_runs_native_cli_and_mirrors_original_results(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'native';repo=root/'repo';repo.mkdir(parents=True)
            source=repo/'sebs/experiments/sql_parallel.py';source.parent.mkdir(parents=True)
            source.write_text('# native source')
            job=root/'jobs/run';job.mkdir(parents=True)
            settings={'run_id':'run','region':'us-east-1','bucket':'reports-bucket','report_prefix':'reports/run/',
                      'source_members':{'sebs/experiments/sql_parallel.py':hashlib.sha256(source.read_bytes()).hexdigest()}}
            (job/'job.json').write_text(json.dumps(settings))
            s3=Mock()
            def client(name,**kw):
                self.assertEqual(name,'s3')
                return s3
            process=Mock();process.pid=12345;process.poll.side_effect=[None,0];process.wait.return_value=0
            def spawn(command,**kw):
                self.assertEqual(command[1:4],['experiment','invoke','sql-parallel'])
                out=job/'out/sql-parallel';out.mkdir(parents=True)
                (out/'status.json').write_text('{"state":"complete","completed":63,"total":63}')
                for name in ['trace.json','tasks.json','runs.json','invocations.json']:
                    (out/name).write_text('{}')
                (out/'task-journal.jsonl').write_bytes(b'{"complete":true}\n{"partial":')
                return process
            def path(value):
                return root if str(value)=='/opt/sebs-parallel/native' else Path(value)
            with patch.object(worker,'Path',side_effect=path),patch.object(worker.subprocess,'Popen',side_effect=spawn), \
                 patch.object(worker.time,'sleep'),patch.object(boto3,'client',side_effect=client):
                worker.run(job)
            result=json.loads((job/'driver-status.json').read_text())
            self.assertEqual(result['state'],'complete')
            self.assertTrue(result['native_cli'])
            self.assertEqual(result['native_status']['completed'],63)
            uploaded={c.kwargs['Key'] for c in s3.put_object.call_args_list}
            self.assertIn('reports/run/sql-parallel/invocations.json',uploaded)
            self.assertIn('reports/run/sql-parallel/runs.json',uploaded)
            journal_calls=[c for c in s3.put_object.call_args_list if c.kwargs['Key'].endswith('task-journal.jsonl')]
            self.assertTrue(journal_calls)
            self.assertTrue(all(c.kwargs['Body']==b'{"complete":true}\n' for c in journal_calls))
            s3.invoke.assert_not_called()

    def test_source_mismatch_stops_before_starting_native_cli(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)/'native';(root/'repo').mkdir(parents=True)
            (root/'repo/source.py').write_text('changed')
            job=Path(folder)/'job';job.mkdir()
            (job/'job.json').write_text(json.dumps({'run_id':'run','region':'us-east-1','bucket':'bucket',
                'report_prefix':'reports/','source_members':{'source.py':'wrong'}}))
            def path(value):return root if str(value)=='/opt/sebs-parallel/native' else Path(value)
            with patch.object(worker,'Path',side_effect=path),patch.object(boto3,'client',return_value=Mock()), \
                 patch.object(worker.subprocess,'Popen') as spawn:
                with self.assertRaises(ValueError):worker.run(job)
            spawn.assert_not_called()
            self.assertEqual(json.loads((job/'driver-status.json').read_text())['state'],'failed')


if __name__=='__main__':unittest.main()

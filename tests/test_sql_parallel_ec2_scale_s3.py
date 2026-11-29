"""Only six new request diagnostics; retain native plans and physical placement."""
import contextlib
import io
from pathlib import Path
import unittest
from unittest.mock import patch
from evaluation.sql import parallel_ec2_scale_s3 as host
from evaluation.sql.parallel_ec2_cluster_s3 import execute_cases
from tests import test_sql_parallel_ec2_cluster_s3 as fixtures


class ScaleS3Tests(unittest.TestCase):
    def test_only_six_new_plans_and_216_stage_tasks(self):
        fixture=fixtures.DiagnosticTests();settings=fixture.settings()
        settings.update(workers=[16,32],nodes=[{'worker':i} for i in range(1,33)])
        with contextlib.redirect_stdout(io.StringIO()):
            runs,tasks=execute_cases(settings,fixture.response,lambda *args:None)
        self.assertEqual(len(runs),6)
        self.assertEqual(len(tasks),216)
        self.assertTrue(all(r['valid'] for r in runs))
        self.assertEqual({r['workers'] for r in runs},{16,32})
        self.assertEqual({t['worker'] for t in tasks},set(range(1,33)))
        q12=next(r for r in runs if r['query']=='q12' and r['workers']==32)
        self.assertEqual(q12['counts']['completed_uploads'],1344)
        self.assertEqual(len(set(t['task_id'] for t in tasks)),216)

    def test_extension_uses_the_existing_guarded_dispatcher(self):
        with patch.object(host,'run_diagnostic') as run:
            host.run(Path('extension'),'new-32')
        args,kwargs=run.call_args
        self.assertEqual(args,(Path('extension'),'new-32',None))
        self.assertEqual(kwargs['workers'],[16,32])
        self.assertIs(kwargs['context_provider'],host.cluster_context)
        self.assertIs(kwargs['stack_provider'],host.owned_stack)
        self.assertIs(kwargs['previous_checker'],host.require_previous_runs)


if __name__=='__main__':unittest.main()

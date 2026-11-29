"""Offline native usage accounting; no cloud requests or benchmark queries."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from evaluation.sql.parallel_cost_report import rows_from, markdown

RATES = {'compute': {'usd_per_unit': .00002}, 'request': {'usd_per_unit': .000001}}


def fixture(root):
    def save(name, value):
        (root / name).write_text(json.dumps(value))
    save('status.json', {'state': 'complete', 'completed': 2, 'total': 2})
    save('runs.json', [
        {'query': 'q6', 'mode': 'single', 'workers': 1, 'run_id': 'base', 'client_s': 8, 'valid': True},
        {'query': 'q6', 'mode': 'parallel', 'workers': 2, 'run_id': 'parallel', 'client_s': 4, 'valid': True}])
    tasks = [{'run_id': run_id, 'request_id': str(i), 'failure': False, 'outcome': 'response'}
             for i, run_id in enumerate(['base', 'parallel', 'parallel', 'parallel'])]
    save('tasks.json', tasks)
    native = {'config': {'experiments': {'architecture': 'x64'},
                        'deployment': {'name': 'aws', 'region': 'us-east-1'}},
              '_invocations': {'function': {str(i): {'stats': {'cold_start': False},
                  'billing': {'_memory': 1024, '_billed_time': seconds * 1000,
                              '_gb_seconds': seconds}} for i, seconds in enumerate([8, 3, 3, 2])}}}
    save('invocations-processed.json', native)
    return native, tasks


class ParallelCostTests(unittest.TestCase):
    def test_counts_every_invocation_and_uses_per_query_cost(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            fixture(root)
            rows, evidence = rows_from(root, RATES)
            base = next(r for r in rows if r['mode'] == 'single' and r['temperature'] == 'all')
            parallel = next(r for r in rows if r['mode'] == 'parallel' and r['temperature'] == 'all')
            self.assertAlmostEqual(base['lambda_usd_per_query'], .000161)
            self.assertAlmostEqual(parallel['lambda_usd_per_query'], .000163)
            self.assertEqual(parallel['native_invocations'], 3)
            self.assertEqual(parallel['speedup'], 2)
            self.assertAlmostEqual(parallel['lambda_cost_efficiency'], 2 * .000161 / .000163)
            self.assertEqual(len(evidence['native_sha256']), 64)
            rendered = markdown({'rows': rows, 'scope': 'test scope', 'metric': 'test metric',
                                 'exclusions': ['S3'], 'rates': {}})
            self.assertIn('| q6 | single | 1 |', rendered)
            self.assertIn('| q6 | parallel | 2 |', rendered)
            self.assertLess(rendered.index('| q6 | single |'),
                            rendered.index('| q6 | parallel |'))
            self.assertIn('Warm-only observations', rendered)

    def test_missing_billing_inconsistent_usage_and_orphans_are_rejected(self):
        for issue in ['missing', 'inconsistent', 'orphan', 'duplicate', 'unknown']:
            with self.subTest(issue=issue), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                native, tasks = fixture(root)
                first = native['_invocations']['function']['0']['billing']
                if issue == 'missing':
                    first['_billed_time'] = None
                elif issue == 'inconsistent':
                    first['_gb_seconds'] = 999
                elif issue == 'orphan':
                    tasks.pop()
                elif issue == 'duplicate':
                    tasks.append(copy.deepcopy(tasks[0]))
                else:
                    tasks[0]['outcome'] = 'unknown'
                (root / 'tasks.json').write_text(json.dumps(tasks))
                (root / 'invocations-processed.json').write_text(json.dumps(native))
                with self.assertRaises(ValueError):
                    rows_from(root, RATES)

    def test_failed_campaign_is_not_silently_reduced_to_successes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            fixture(root)
            (root / 'status.json').write_text(json.dumps({'state': 'failed', 'completed': 1, 'total': 2}))
            with self.assertRaisesRegex(ValueError, 'complete'):
                rows_from(root, RATES)

    def test_temperature_requires_all_tasks_known_warm(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            native, _ = fixture(root)
            native['_invocations']['function']['1']['stats']['cold_start'] = True
            (root / 'invocations-processed.json').write_text(json.dumps(native))
            rows, _ = rows_from(root, RATES)
            cold = next(r for r in rows if r['mode'] == 'parallel' and r['temperature'] == 'cold')
            self.assertIsNone(cold['speedup'])  # No cold single-Lambda baseline.
            self.assertFalse(any(r['mode'] == 'parallel' and r['temperature'] == 'warm' for r in rows))


if __name__ == '__main__':
    unittest.main()

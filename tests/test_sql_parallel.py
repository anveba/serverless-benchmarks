"""Offline checks for distributed SQL scheduling and native SeBS integration."""
import importlib.util
import json
import shutil
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import duckdb
from sebs.experiments.config import Config
from sebs.experiments.sql_parallel import SqlParallel, parallel_query, schedule, split_files, validate_settings, summarize
from sebs.faas.function import ExecutionResult
from sebs.utils import serialize

ROOT = Path(__file__).resolve().parents[1]
BENCH = ROOT / 'benchmarks/700.analytics/710.sql-query/python'


def load_function():
    name = 'sql_parallel_fixture'
    package = types.ModuleType(name)
    package.__path__ = [str(BENCH)]
    storage = types.ModuleType(name + '.storage')
    storage.storage = Mock()
    with patch.dict(sys.modules, {name: package, name + '.storage': storage}):
        spec = importlib.util.spec_from_file_location(name + '.function', BENCH / 'function.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


def response(body, failed=False):
    result = ExecutionResult()
    result.request_id = str(time.perf_counter_ns())
    result.output = {'result': {'result': body}}
    result.stats.failure = failed
    return result


class SqlParallelTests(unittest.TestCase):
    def test_settings_roundtrip_and_invalid_controls(self):
        raw = json.loads((ROOT / 'configs/sql-parallel-aws.example.json').read_text())['experiments']
        cfg = Config.deserialize(raw)
        self.assertEqual(Config.deserialize(cfg.serialize()).experiment_settings('sql-parallel'),
                         raw['sql-parallel'])
        for change in [{'workers': []}, {'workers': [True]}, {'workers': [2, 2]},
                       {'workers': [0]}, {'workers': [65]}, {'queries': ['q21']},
                       {'queries': [None]}, {'queries': ['q6', 'q6']}, {'profile': 1},
                       {'threads': 0}, {'repetitions': -1}, {'oops': 1},
                       {'duckdb-memory-mb': 3000}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_settings(change)

    def test_files_exactly_once_and_rotated_baseline(self):
        files = [str(i) for i in range(13)]
        groups = split_files(files, 8)
        self.assertEqual(sorted(sum(groups, [])), sorted(files))
        self.assertEqual(len(groups), 8)
        self.assertEqual(len(split_files(files, 64)), 13)
        with self.assertRaises(ValueError):
            split_files([], 2)
        plan = schedule(validate_settings({'repetitions': 2}))
        self.assertEqual(len(plan), 12)
        self.assertEqual(plan[0]['mode'], 'single')
        self.assertEqual(plan[6]['mode'], 'parallel')
        self.assertIn({'repetition': 1, 'query': 'q6', 'mode': 'parallel', 'workers': 1}, plan)

    def test_partial_outputs_are_only_reducer_inputs(self):
        calls = []
        def stage(name, tasks, workers):
            calls.append((name, tasks, workers))
            if name == 'partial':
                return [{'result': {'key': 'produced-' + str(i)}} for i in range(len(tasks))]
            return [{'result': {'rows': [[42]]}}]
        self.assertEqual(parallel_query('q6', {'lineitem': ['a', 'b', 'c']}, 2, 'run-a', stage), [[42]])
        self.assertEqual(calls[1][1][0]['inputs'], {'partials': ['produced-0', 'produced-1']})
        self.assertEqual(calls[1][2], 1)

    def test_failed_stage_never_submits_reducer_and_records_other_tasks(self):
        experiment = SqlParallel(Config())
        experiment._input = {'bucket': {}, 'tables': {}}
        experiment._options = {}
        experiment._current = 'failed-run'
        experiment._stages, experiment._tasks, experiment._runs = [], [], []
        experiment._lock = threading.Lock()
        experiment._results = Mock()
        experiment._checkpoint = Mock()
        experiment._journal = Mock()
        experiment._function = Mock()
        experiment._trigger = Mock()
        experiment._trigger.sync_invoke.side_effect = [TimeoutError('unknown outcome'), response({'key': 'ok'})]
        with self.assertRaisesRegex(RuntimeError, 'Stage failed'):
            parallel_query('q6', {'lineitem': ['a', 'b']}, 2, 'run', experiment._stage)
        self.assertEqual(experiment._trigger.sync_invoke.call_count, 2)
        self.assertEqual(len(experiment._tasks), 2)
        failed = next(r for r in experiment._tasks if r['failure'])
        self.assertEqual(failed['outcome'], 'unknown')
        experiment._checkpoint.assert_not_called()
        self.assertEqual(experiment._journal.call_count, 2)

    def test_stage_concurrency_and_no_input_mutation(self):
        e = SqlParallel(Config())
        e._input = {'queries': ['q6']}
        e._options = {'threads': 2, 'memory_limit_mb': 1536, 'profile': False}
        e._current = 'concurrent'
        e._tasks, e._runs, e._stages = [], [], []
        e._lock = threading.Lock()
        e._results, e._function, e._checkpoint = Mock(), Mock(), Mock()
        e._journal = Mock()
        counts = {'active': 0, 'peak': 0}
        lock = threading.Lock()
        def invoke(payload):
            self.assertEqual(payload['threads'], 2)
            with lock:
                counts['active'] += 1
                counts['peak'] = max(counts['peak'], counts['active'])
            time.sleep(.01)
            with lock:
                counts['active'] -= 1
            return response({'key': 'output'})
        e._trigger = SimpleNamespace(sync_invoke=invoke)
        e._stage('partial', [{'stage': 'q6.partial'}] * 6, 2)
        self.assertEqual(counts['peak'], 2)
        self.assertNotIn('operation', e._input)

    def test_stage_records_checkpoint_cost_without_changing_task_latency(self):
        e = SqlParallel(Config())
        e._input, e._options, e._current = {}, {}, 'timing'
        e._tasks, e._runs, e._stages = [], [], []
        e._lock = threading.Lock()
        e._results, e._function = Mock(), Mock()
        e._trigger = SimpleNamespace(sync_invoke=lambda payload: response({'key': 'ok'}))
        # Deliberately slow journal isolates recording from invocation timing.
        e._checkpoint = Mock(side_effect=AssertionError('Full snapshot in timed stage'))
        e._journal = lambda record, execution: time.sleep(.02)
        e._stage('partial', [{'stage': 'q6.partial'}] * 2, 2)
        stage = e._stages[0]
        e._checkpoint.assert_not_called()
        self.assertEqual(len(e._tasks), 2)
        self.assertGreaterEqual(stage['checkpoint_s'], .04)
        self.assertAlmostEqual(stage['checkpoint_s'], sum(t['checkpoint_s'] for t in e._tasks))
        for task in e._tasks:
            self.assertGreaterEqual(task['checkpoint_s'], .02)
            self.assertGreaterEqual(task['recorded_s'], task['response_done_s'] + task['checkpoint_s'])
            self.assertAlmostEqual(task['client_s'], task['response_done_s'] - task['started_s'])
        self.assertGreaterEqual(stage['wall_s'], stage['checkpoint_s'])

    def test_complete_run_validates_outside_query_clock_and_guards_replay(self):
        raw = json.loads((ROOT / 'configs/sql-parallel-aws.example.json').read_text())['experiments']
        e = SqlParallel(Config.deserialize(raw))
        e._settings = validate_settings({'workers': [1, 2], 'repetitions': 1})
        e._input = {'queries': ['q6'], 'scale_factor': 1, 'tables': {'lineitem': ['a', 'b']}}
        e._function = SimpleNamespace(name='fixture')
        e._deployment = SimpleNamespace(config=None)
        e._storage = None
        e._benchmark = Mock()
        e._benchmark.validate_output.return_value = None
        def invoke(payload):
            if payload.get('operation') != 'stage':
                return response({'queries': {'q6': [[42]]}})
            return response({'rows': [[42]]} if payload['stage'].endswith('.final') else {'key': 'partial'})
        e._trigger = SimpleNamespace(sync_invoke=invoke)
        with tempfile.TemporaryDirectory() as directory:
            e._out = Path(directory)
            e.run()
            state = json.loads((e._out / 'status.json').read_text())
            self.assertEqual(state['state'], 'complete')
            self.assertEqual(state['completed'], 3)
            records = json.loads((e._out / 'runs.json').read_text())
            self.assertTrue(all(r['valid'] for r in records))
            self.assertEqual(len(json.loads((e._out / 'tasks.json').read_text())), 6)
            self.assertTrue((e._out / 'invocations.json').exists())
            journal = [json.loads(line) for line in (e._out / 'task-journal.jsonl').read_text().splitlines()]
            self.assertEqual(len(journal), 6)
            native = json.loads((e._out / 'invocations.json').read_text())['_invocations']['fixture']
            for entry in journal:
                self.assertEqual(entry['execution'], native[entry['task']['request_id']])
            self.assertTrue(json.loads((e._out / 'trace.json').read_text())['coordinator_timing'].startswith('v2:'))
            summary = summarize(e._out)
            self.assertEqual(len(summary), 3)
            self.assertTrue(all(r['billed_GB_seconds'] is None for r in summary))
            with self.assertRaisesRegex(ValueError, 'already recorded'):
                e.run()

    def test_incremental_evidence_preserves_billing_failure_and_growing_history(self):
        e = SqlParallel(Config())
        e._function = SimpleNamespace(name='fixture')
        billed = response({'key': 'partial'})
        billed.billing.billed_time = 123
        billed.billing.memory = 3008
        with tempfile.TemporaryDirectory() as directory:
            e._out = Path(directory)
            # An accumulated history must never be serialized by the journal.
            e._tasks = [object()] * 1000
            e._journal({'run_id': 'run', 'task': 0, 'failure': False}, billed)
            first_size = (e._out / 'task-journal.jsonl').stat().st_size
            e._journal({'run_id': 'run', 'task': 1, 'failure': False}, billed)
            self.assertEqual((e._out / 'task-journal.jsonl').stat().st_size, 2 * first_size)
            e._journal({'run_id': 'run', 'task': 2, 'failure': True, 'outcome': 'unknown'}, None)
            entries = [json.loads(line) for line in (e._out / 'task-journal.jsonl').read_text().splitlines()]
            self.assertEqual(entries[0]['execution'], json.loads(serialize(billed)))
            self.assertIsNone(entries[-1]['execution'])
            self.assertTrue(entries[-1]['task']['failure'])
            with self.assertRaisesRegex(ValueError, 'already recorded'):
                e.run()

    def test_failed_run_finalizes_native_reports_and_keeps_journal(self):
        raw = json.loads((ROOT / 'configs/sql-parallel-aws.example.json').read_text())['experiments']
        e = SqlParallel(Config.deserialize(raw))
        e._settings = validate_settings({'workers': [1], 'repetitions': 1})
        e._input = {'queries': ['q6'], 'tables': {'lineitem': ['a']}}
        e._function = SimpleNamespace(name='fixture')
        e._deployment = SimpleNamespace(config=None)
        e._benchmark, e._storage = Mock(), None
        failed = response({}, failed=True)
        failed.billing.billed_time, failed.billing.memory = 234, 3008
        e._trigger = SimpleNamespace(sync_invoke=Mock(return_value=failed))
        with tempfile.TemporaryDirectory() as directory:
            e._out = Path(directory)
            with self.assertRaisesRegex(RuntimeError, 'Stage failed'):
                e.run()
            e._trigger.sync_invoke.assert_called_once()
            self.assertEqual(json.loads((e._out / 'status.json').read_text())['state'], 'failed')
            entry = json.loads((e._out / 'task-journal.jsonl').read_text())
            native = json.loads((e._out / 'invocations.json').read_text())['_invocations']['fixture']
            self.assertEqual(entry['execution'], native[failed.request_id])
            self.assertTrue(entry['task']['failure'])
            self.assertEqual(entry['execution']['billing']['_billed_time'], 234)
            self.assertEqual(len(json.loads((e._out / 'tasks.json').read_text())), 1)
            e._benchmark.validate_output.assert_not_called()

    def test_efficiency_uses_per_query_usage_and_preserves_missing_billing(self):
        runs = [
            {'query': 'q6', 'mode': 'single', 'workers': 1, 'run_id': 'base-cold', 'client_s': 10, 'valid': True},
            {'query': 'q6', 'mode': 'single', 'workers': 1, 'run_id': 'base-warm', 'client_s': 6, 'valid': True},
            {'query': 'q6', 'mode': 'parallel', 'workers': 16, 'run_id': 'parallel', 'client_s': 4, 'valid': True}]
        tasks = [{'run_id': r['run_id'], 'request_id': str(i), 'outcome': 'response',
                  'cold_start': i == 0} for i, r in enumerate(runs)]
        native = {'_invocations': {'function': {str(i): {
            'billing': {'_memory': 1024, '_billed_time': duration},
            'stats': {'cold_start': i == 0}} for i, duration in enumerate([10000, 6000, 12000])}}}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            for name, data in [('runs.json', runs), ('tasks.json', tasks), ('invocations.json', native)]:
                (path / name).write_text(json.dumps(data))
            rows = summarize(path)
            parallel = rows[1]
            self.assertEqual(parallel['speedup'], 2)
            self.assertEqual(parallel['relative_compute_usage'], 1.5)
            self.assertAlmostEqual(parallel['compute_efficiency'], 4/3)
            self.assertEqual(rows[0]['temperature']['cold']['runs'], 1)
            self.assertEqual(rows[0]['temperature']['warm']['mean_s'], 6)
            self.assertEqual(parallel['temperature']['warm']['speedup'], 1.5)
            self.assertEqual(parallel['temperature']['warm']['compute_efficiency'], .75)
            del native['_invocations']['function']['2']['billing']['_billed_time']
            (path / 'invocations.json').write_text(json.dumps(native))
            self.assertIsNone(summarize(path)[1]['compute_efficiency'])
            self.assertTrue((path / 'summary.md').exists())

    def test_explicit_runtime_limits_and_profile_off(self):
        f = load_function()
        for options in [{'threads': True}, {'threads': 0}, {'memory_limit_mb': -1}, {'profile': 1}]:
            with self.assertRaises(ValueError):
                f.validate_event(options)
        con = Mock()
        with patch.object(f, 'memory_limit_mb', return_value=3008), \
             patch.object(f.duckdb, 'connect', return_value=con):
            f.connect('/tmp/fixture', 'download', {'threads': 1, 'memory_limit_mb': 1536})
        self.assertEqual(con.execute.call_args.args[0], "SET memory_limit='1536MB'")
        rows, measures = f.run_statement(con, '/tmp/unused', lambda: [[42]], False)
        self.assertEqual(rows, [[42]])
        self.assertIsNone(measures['get_requests'])
        self.assertFalse(any('profiling' in str(c) for c in con.execute.call_args_list))

    def test_all_distributed_plans_match_whole_queries_offline(self):
        """Use real DuckDB, Parquet and local intermediates, without extensions or AWS."""
        f = load_function()
        with tempfile.TemporaryDirectory() as directory, duckdb.connect() as con:
            base = Path(directory)
            con.execute("CREATE TABLE lineitem(l_orderkey BIGINT,l_quantity DECIMAL(15,2),"
                        "l_extendedprice DECIMAL(15,2),l_discount DECIMAL(15,2),l_tax DECIMAL(15,2),"
                        "l_returnflag VARCHAR,l_linestatus VARCHAR,l_shipdate DATE,l_commitdate DATE,"
                        "l_receiptdate DATE,l_shipmode VARCHAR)")
            con.execute("INSERT INTO lineitem VALUES "
                        "(1,5,100,.06,.02,'A','F','1994-01-02','1994-01-03','1994-01-05','MAIL'),"
                        "(2,8,200,.07,.01,'A','F','1994-02-02','1994-02-03','1994-02-05','SHIP'),"
                        "(3,30,300,.04,.01,'N','O','1999-01-01','1999-01-02','1999-01-03','RAIL')")
            con.execute("CREATE TABLE orders(o_orderkey BIGINT,o_orderpriority VARCHAR)")
            con.execute("INSERT INTO orders VALUES (1,'1-URGENT'),(2,'3-MEDIUM'),(3,'2-HIGH')")
            tables = {}
            for table in ['lineitem', 'orders']:
                tables[table] = []
                for part in range(2):
                    path = base / f'{table}-{part}.parquet'
                    con.execute(f"COPY (SELECT * FROM {table} WHERE "
                                f"{'l' if table == 'lineitem' else 'o'}_orderkey % 2={part}) "
                                f"TO '{path}' (FORMAT parquet)")
                    tables[table].append(str(path))
            uploads = []
            def upload(bucket, key, path):
                target = base / f'uploaded-{len(uploads)}.parquet'
                shutil.copyfile(path, target)
                uploads.append(target)
                return str(target)
            f.client.upload.side_effect = upload
            f.client.download.side_effect = lambda bucket, key, path: shutil.copyfile(key, path)
            def stage(name, tasks, limit):
                outputs = []
                for task in tasks:
                    event = {'operation': 'stage', 'bucket': {'bucket': 'sebs-benchmarks-fixture',
                             'output': 'output'}, 'access_mode': 'download', 'profile': False,
                             'threads': 1, 'memory_limit_mb': 128, **task}
                    response = f.handler(event)
                    self.assertGreaterEqual(response['result']['bytes_written'], 0)
                    if task['output']['type'] == 'object':
                        self.assertEqual(response['result']['bytes_written'],
                                         Path(response['result']['key']).stat().st_size)
                    outputs.append(response)
                return outputs
            for query in ['q1', 'q6', 'q12']:
                expected = f.fetch_rows(con, f.queries.QUERIES[query])
                for workers in [1, 2, 4]:
                    actual = parallel_query(query, tables, workers, 'run', stage)
                    self.assertEqual(len(actual), len(expected))
                    for row, reference in zip(actual, expected):
                        self.assertEqual(len(row), len(reference))
                        for value, wanted in zip(row, reference):
                            if isinstance(wanted, (int, float)):
                                self.assertAlmostEqual(float(value), float(wanted), places=6)
                            else:
                                self.assertEqual(value, wanted)


if __name__ == '__main__':
    unittest.main()

import importlib.util
from pathlib import Path
import tempfile
import unittest
import json
from unittest.mock import patch

import duckdb


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + '.py'))
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


try:
    from evaluation.sql import duckdb_overhead as control, duckdb_overhead_runner as runner
except ImportError:
    runner = load('duckdb_overhead_runner')
    control = load('duckdb_overhead')
ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / 'benchmarks').is_dir(): ROOT = Path.cwd()
original_queries = runner.queries
def local_queries():
    path = ROOT / 'benchmarks/700.analytics/710.sql-query/python/queries.py'
    spec = importlib.util.spec_from_file_location('test_diagnostic_sql', path)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module
runner.queries = local_queries


class RunnerTests(unittest.TestCase):
    def test_local_query_both_profiling_modes_have_equal_answers_and_real_phase_times(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'data.parquet'
            with duckdb.connect() as con:
                con.execute("""COPY (SELECT * FROM (VALUES
                    (100.0, 0.06, DATE '1994-06-01', 10),
                    (200.0, 0.05, DATE '1994-07-01', 20),
                    (999.0, 0.06, DATE '1995-01-01', 10))
                    AS t(l_extendedprice,l_discount,l_shipdate,l_quantity)) TO ? (FORMAT PARQUET)""", [str(path)])
            outputs = []
            for threads,profile in ((1,False),(2,False),(2,True)):
                output = runner.execute({'query': 'q6', 'mode': 'local', 'profile': profile,'threads':threads},
                                        {'files': [{'table': 'lineitem', 'path': str(path)}]})
                outputs.append(output)
                self.assertEqual(output['result']['queries']['q6'], [[16.0]])
                self.assertTrue(all(v >= 0 for v in output['measurement'].values()))
                self.assertLessEqual(sum(v for k, v in output['measurement'].items() if k != 'handler_s' and not k.endswith('_cpu_s')),
                                     output['measurement']['handler_s'] + .001)
                self.assertEqual(output['configuration']['threads'], threads)
                self.assertIn('sql_user_cpu_s',output['measurement'])
                self.assertIn('extension_user_cpu_s',output['measurement'])
                self.assertEqual(output['configuration']['memory_limit'], '1536MB')
            self.assertIsNone(outputs[0]['io'])
            self.assertIsInstance(outputs[2]['io']['http_requests'], dict)

    def test_cpu_controls_have_independent_exact_answers_and_no_parquet_or_extensions(self):
        from evaluation.sql import duckdb_overhead_replay as replay
        for query in ('cpu_scan','cpu_group'):
            for threads in (1,2):
                with patch.object(runner,'queries',side_effect=AssertionError('TPC-H must not load')):
                    result=runner.execute({'query':query,'mode':'memory','threads':threads}, {})
                self.assertEqual(result['result']['queries'][query],replay.control_answers()[query])
                self.assertEqual(result['configuration']['threads'],threads)
                self.assertGreaterEqual(result['measurement']['setup_s'],0.)
                self.assertIn('sql_user_cpu_s',result['measurement'])
                self.assertIsNone(result['io'])

    def test_cpu_operator_profile_keeps_real_duckdb_2_tree_and_exact_answer(self):
        from evaluation.sql import duckdb_overhead_replay as replay
        result=runner.execute({'query':'cpu_group','mode':'memory','threads':2,'profile':True},{})
        self.assertEqual(result['result']['queries']['cpu_group'],replay.control_answers()['cpu_group'])
        operators=replay.profile_operators(result['io']['operator_profile'])
        names={node['type'] for node in operators}
        self.assertIn('TABLE_SCAN',names);self.assertIn('HASH_GROUP_BY',names)
        self.assertTrue(all(node['timing_s']>=0 for node in operators))
        self.assertEqual(result['io']['http_requests'],{})
        self.assertIn('sql_cgroup',result)

    def test_minimal_control_does_not_open_duckdb_or_load_tpch(self):
        with patch.object(duckdb,'connect',side_effect=AssertionError('No DuckDB')) as connect,\
             patch.object(runner,'queries',side_effect=AssertionError('No TPC-H')):
            result=runner.execute({'query':'minimal','mode':'memory','threads':1}, {})
        self.assertEqual(result['result']['queries']['minimal'],[[1]])
        self.assertIsNone(result['configuration']['duckdb']);connect.assert_not_called()
        for query,mode in (('cpu_scan','local'),('q6','memory')):
            with self.assertRaises(ValueError):runner.execute({'query':query,'mode':mode},{})

    def test_equivalent_expressions_match_on_every_fixed_input_and_independent_totals(self):
        from evaluation.sql import duckdb_overhead_replay as replay
        with duckdb.connect(config={'threads':1}) as con:
            con.execute('CREATE TABLE diagnostic_input AS SELECT i FROM range(20000000) t(i)')
            mismatches=con.execute('SELECT count(*) FILTER (WHERE i % 32 <> (i & 31)), count(*) FILTER (WHERE i % 97 <> i - (((i * 11335171421) >> 40) * 97)) FROM diagnostic_input').fetchone()
            self.assertEqual(mismatches,(0,0))
            for query in replay.EXPRESSION_CASES:
                self.assertEqual([list(row) for row in con.execute(runner.CONTROL_SQL[query]).fetchall()],replay.expression_answers()[query])
        # Exercise the request runner's 20-million-row preparation and profiler as deployed.
        result=runner.execute({'query':'expr_mul97','mode':'memory','threads':1,'profile':True},{})
        self.assertEqual(result['result']['queries']['expr_mul97'],replay.expression_answers()['expr_mul97'])
        self.assertIn('operator_profile',result['io'])

    def test_materialized_q6_matches_parquet_and_rejects_preparation_spill(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as temp:
            source=Path(temp)/'lineitem.parquet'
            with duckdb.connect() as con:
                con.execute("COPY (SELECT 100.0 AS l_extendedprice, 0.06 AS l_discount, DATE '1994-06-01' AS l_shipdate, 10 AS l_quantity) TO ? (FORMAT PARQUET)",[str(source)])
            manifest={'files':[{'table':'lineitem','path':str(source)}]}
            for mode in ('local','materialized'):
                result=runner.execute({'query':'q6','mode':mode,'threads':1,'profile':True},manifest)
                self.assertEqual(result['result']['queries']['q6'],[[6.0]])
                self.assertEqual(result['configuration']['mode'],mode)
                self.assertEqual(result['io']['operator_profile']['system']['peak_temp_dir_size'],0)
            fake=SimpleNamespace(TABLES={'q6':['lineitem']},QUERIES={'q6':'SELECT * FROM missing_should_not_run'})
            with patch.object(runner,'queries',return_value=fake),patch.object(Path,'rglob',return_value=[source]):
                with self.assertRaisesRegex(RuntimeError,'preparation spilled'):
                    runner.execute({'query':'q6','mode':'materialized','threads':1,'profile':False},manifest)

    def test_noop_does_not_need_data_or_credentials(self):
        output = runner.execute({'query': 'noop'}, {})
        self.assertTrue(output['result']['ok'])

    def test_unrecognized_sql_mode_and_nonboolean_profile_are_rejected(self):
        for event in ({'query': 'DROP TABLE lineitem'}, {'query': 'q6', 'mode': 'download-anything'},
                      {'query': 'q6', 'profile': 'false'}, {'query':'q6','threads':True},
                      {'query':'q6','threads':0},{'query':'q6','threads':3}):
            with self.assertRaises(ValueError): runner.execute(event, {})

    def test_input_hash_check_detects_changed_files_before_any_aws_call(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); path = root / 'file'; path.write_bytes(b'x')
            files = [{'path': str(path), 'bytes': 1, 'sha256': control.digest(path), 'table': table, 'name': table}
                     for table in ('customer', 'orders', 'lineitem', 'supplier', 'nation')]
            (root / 'local-data.json').write_text(json.dumps({'duckdb': '2.0.0', 'scale_factor': 1, 'files': files}))
            self.assertEqual(len(control.check_data(root)['files']), 5)
            path.write_bytes(b'y')
            with self.assertRaisesRegex(ValueError, 'changed'): control.check_data(root)


if __name__ == '__main__': unittest.main()

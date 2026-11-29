import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / 'benchmarks').is_dir(): ROOT = Path.cwd()
sys.path.insert(0, str(ROOT))
from evaluation.sql import duckdb_overhead_runner as runner


def load(name, staged=False):
    path = Path(__file__).with_name(name + '.py') if staged else ROOT / 'evaluation/sql' / (name + '.py')
    spec = importlib.util.spec_from_file_location('evaluation.sql.' + name, path)
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


STAGED = not (ROOT / 'evaluation/sql/duckdb_overhead_build.py').exists()
build = load('duckdb_overhead_build', STAGED)


class ArtifactTests(unittest.TestCase):
    def test_manifest_keeps_hashes_but_uses_remote_paths_and_keys(self):
        data = {'files': [{'table':'lineitem','name':'data.parquet','path':'/home/private/file',
                          'bytes':17,'sha256':'digest'}]}
        result = build.manifest(data, {'bucket':'bucket','region':'us-east-1'})
        self.assertEqual(result['files'][0]['key'], 'inputs/sf1/lineitem/data.parquet')
        self.assertEqual(result['files'][0]['path'], '/tmp/sebs-overhead-data/lineitem/data.parquet')
        self.assertNotIn('/home/private', json.dumps(result))

    def test_entry_environment_marker_and_input_validation(self):
        with patch.dict(sys.modules, {'duckdb_overhead_runner':runner}), patch.dict(os.environ):
            app = load('duckdb_overhead_entry', STAGED)
        with tempfile.TemporaryDirectory() as temp:
            app.__file__ = str(Path(temp) / 'entry.py')
            (Path(temp) / 'manifest.json').write_text('{}')
            first = app.handler({'query':'noop'}, None)
            second = app.handler({'query':'noop'}, None)
            self.assertTrue(first['environment']['first_request'])
            self.assertFalse(second['environment']['first_request'])
            self.assertEqual(first['environment']['id'], second['environment']['id'])
            with self.assertRaises(ValueError): app.handler({'query':'noop','sql':'arbitrary'}, None)
            with self.assertRaises(ValueError): app.handler([], None)

    def test_build_packages_only_frozen_sources_and_records_runtime_without_cloud_calls(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            source_dir = Path(build.__file__).parent
            sql = ROOT / 'benchmarks/700.analytics/710.sql-query/python/queries.py'
            # A staged builder is pointed at a synthetic repository for the source allowlist.
            if STAGED:
                repo = folder / 'repo'; source_dir = repo / 'evaluation/sql'; source_dir.mkdir(parents=True)
                for name in ('duckdb_overhead_runner.py','duckdb_overhead_entry.py'):
                    source_dir.joinpath(name).write_bytes(Path(build.__file__).with_name(name).read_bytes())
                target = repo / 'benchmarks/700.analytics/710.sql-query/python/queries.py'
                target.parent.mkdir(parents=True); target.write_bytes(sql.read_bytes())
                sql = target
            preflight = {'quota_headroom':True,'region':'us-east-1','account':'123456789012',
                'source_sha256':{'runner':build.digest(source_dir/'duckdb_overhead_runner.py'),'queries':build.digest(sql)}}
            build.save(folder/'preflights/test.json',preflight)
            build.save(folder/'local-data.json',{'duckdb':'2.0.0','scale_factor':1,'files':[]})
            calls = []
            def run(command, **kwargs):
                calls.append(command)
                if command[:2] == ['docker','run']:
                    build.save(folder/'build/runtime.json',{'python':'3.12.0 fixture','duckdb':'2.0.0','packages':{}})
            with patch.object(build,'check_data',return_value={'files':[]}), \
                 patch.object(build.subprocess,'run',side_effect=run), \
                 patch.object(build.subprocess,'check_output',return_value='[{"Id":"sha256:fixture","RepoDigests":[],"Os":"linux","Architecture":"amd64"}]'), \
                 patch.object(build,'__file__',str(source_dir/'duckdb_overhead_build.py')):
                build.build(folder)
                with self.assertRaisesRegex(ValueError,'already exists'): build.build(folder)
            result = json.loads((folder/'build/build-status.json').read_text())
            self.assertEqual(result['resources_created'],0)
            self.assertEqual(result['archive_sha256'],build.digest(folder/'build/diagnostic.zip'))
            with ZipFile(folder/'build/diagnostic.zip') as archive:
                self.assertEqual(set(archive.namelist()),{'duckdb_overhead_runner.py','duckdb_overhead_entry.py','queries.py','manifest.json'})
            command = next(c for c in calls if c[:2]==['docker','run'])
            self.assertIn('sha256:fixture',command)
            self.assertNotIn('--env-file',command)
            self.assertEqual([command[i+1] for i,v in enumerate(command) if v=='--env'],['PYTHONDONTWRITEBYTECODE=1'])


if __name__ == '__main__': unittest.main()

"""Offline diagnostic preparation must preserve input identity and reject drift."""
import base64
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('s3_prepare', Path(__file__).parents[1] / 'evaluation/sql/parallel_s3_prepare.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class PrepareTests(unittest.TestCase):
    def test_freeze_and_reject_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw = b'test frozen package'
            sha = hashlib.sha256(raw).hexdigest()
            (root / 'package.zip').write_bytes(raw)
            data = {'bucket': {}, 'tables': {}, 'scale_factor': 10, 'access_mode': 'httpfs'}
            attachment = {'schema_version': 1, 'account': '123', 'region': 'us-east-1',
                          'deployment': {'credentials': {'account_id': '123'}},
                          'input': data, 'input_identity': hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest(),
                          'expected': {}, 'input_objects': [], 'concurrency_budget': 1000, 'code_sha256': 'old'}
            plan = {'account': '123', 'region': 'us-east-1', 'input': data, 'input_objects': [], 'expected': {},
                    'package_sha256': sha, 'lambda_code_sha256': base64.b64encode(bytes.fromhex(sha)).decode()}
            config = {'deployment': {'name': 'aws'}, 'experiments': {'architecture': 'x64',
                      'runtime': {'language': 'python', 'version': '3.12'}, 'update_code': True,
                      'sql-parallel': {'profile': True, 's3-accounting': True, 'memory': 3008,
                                       'threads': 2, 'duckdb-memory-mb': 1536}}}
            for name, value in [('original.json', attachment), ('plan.json', plan), ('base.json', config)]:
                (root / name).write_text(json.dumps(value))
            def run():
                return module.prepare(root / 'original.json', root, root / 'base.json', root / 'prepared')
            self.assertEqual(run()['logical_queries'], 12)
            self.assertEqual(run()['logical_queries'], 12)  # Identical rerun is harmless.
            saved = json.loads((root / 'prepared/attachment.json').read_text())
            self.assertEqual(saved['input_identity'], attachment['input_identity'])
            self.assertEqual(saved['input'], data)
            settings = json.loads((root / 'prepared/config.json').read_text())['experiments']
            self.assertFalse(settings['update_code'])
            self.assertFalse(settings['update_storage'])
            self.assertEqual(settings['sql-parallel']['workers'], [1, 2, 16])
            (root / 'prepared/config.json').write_text('{}')
            with self.assertRaisesRegex(ValueError, 'already exists'):
                run()
            (root / 'package.zip').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'package does not match'):
                run()


if __name__ == '__main__':
    unittest.main()

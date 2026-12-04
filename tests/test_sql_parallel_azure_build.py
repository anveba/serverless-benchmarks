"""Frozen core/native library parity across AWS and Azure ZIP layouts."""
from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile
from evaluation.sql.parallel_azure_build import verify_archive


class AzureParallelBuildTests(unittest.TestCase):
    def check(self,prefix,changed=False):
        with tempfile.TemporaryDirectory() as folder:
            aws=Path(folder)/'aws.zip';azure=Path(folder)/'azure.zip'
            with ZipFile(aws,'w') as z:
                z.writestr('function/function.py',b'core');z.writestr('function/queries.py',b'queries')
                z.writestr(prefix+'_duckdb.abi3.so',b'native')
            with ZipFile(azure,'w') as z:
                z.writestr('handler/function.py',b'core');z.writestr('handler/queries.py',b'queries')
                z.writestr('.python_packages/lib/site-packages/_duckdb.abi3.so',b'changed' if changed else b'native')
            return verify_archive(azure,aws)
    def test_native_library_already_under_site_packages(self):
        self.assertEqual(self.check('.python_packages/lib/site-packages/'),['.python_packages/lib/site-packages/_duckdb.abi3.so'])
    def test_native_library_at_aws_zip_root(self):
        self.assertEqual(self.check(''),['_duckdb.abi3.so'])
    def test_changed_native_library_is_rejected(self):
        with self.assertRaisesRegex(ValueError,'native library differs'):self.check('',changed=True)


if __name__=='__main__':unittest.main()

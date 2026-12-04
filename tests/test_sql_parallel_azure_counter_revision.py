import tempfile,unittest
from pathlib import Path
from zipfile import ZipFile,ZipInfo
from evaluation.sql.parallel_azure_counter_revision import package_revision
class CounterPackageTests(unittest.TestCase):
 def test_counter_read_permission_changes_without_sql_byte_changes(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);source=root/'counter.py';source.write_bytes(b'counter')
   old=root/'old.zip';new=root/'new.zip'
   with ZipFile(old,'w') as z:
    i=ZipInfo('handler/blob_accounting.py');i.external_attr=0o600<<16;z.writestr(i,b'counter');z.writestr('handler/function.py',b'frozen SQL')
   self.assertEqual(package_revision(old,new,source,True),[])
   with ZipFile(new) as z:
    self.assertEqual(z.read('handler/function.py'),b'frozen SQL')
    self.assertEqual(z.getinfo('handler/blob_accounting.py').external_attr>>16 & 0o777,0o644)

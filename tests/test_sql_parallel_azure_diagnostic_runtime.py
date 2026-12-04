import contextlib,importlib.util,io,json,sys,threading,types,unittest
from pathlib import Path
from unittest.mock import patch
import http.client
ROOT=Path(__file__).resolve().parents[1]
class DiagnosticTransportTests(unittest.TestCase):
 def test_error_capture_keeps_standard_https_constructor(self):
  def load(name,path):
   spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module
  accounting=load('diagnostic_blob_accounting',ROOT/'benchmarks/wrappers/azure/python/blob_accounting.py')
  handler=types.ModuleType('handler');handler.blob_accounting=accounting
  runtime=types.ModuleType('parallel_azure_runtime');runtime.Application=type('Application',(),{'execute':lambda *a:None});runtime.inspect=lambda *a:{}
  original=http.client.HTTPSConnection
  with patch.dict(sys.modules,{'handler':handler,'parallel_azure_runtime':runtime}):
   diagnostic=load('diagnostic_runtime_probe',ROOT/'evaluation/sql/parallel_azure_diagnostic_runtime.py');diagnostic.install()
   self.assertIs(http.client.HTTPSConnection,original)
   connection=http.client.HTTPSConnection('localhost');connection.close()
   self.assertNotEqual(accounting.Accounting.__module__,'diagnostic_blob_accounting')

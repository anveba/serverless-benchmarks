import http.client,io,json,os,threading,unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import patch
from urllib.request import Request,urlopen
from evaluation.sql import parallel_azure_blob_accounting_process as counter

class ProcessCounterTests(unittest.TestCase):
 def test_streaming_forwarding_and_bounded_concurrency(self):
  class Backend(BaseHTTPRequestHandler):
   def log_message(self,*args):pass
   def do_GET(self):self.send_response(200);self.send_header('Content-Length','3');self.end_headers();self.wfile.write(b'abc')
   def do_PUT(self):
    left=int(self.headers['Content-Length'])
    while left:left-=len(self.rfile.read(min(left,8192)))
    self.send_response(201);self.send_header('Content-Length','0');self.end_headers()
  backend=ThreadingHTTPServer(('127.0.0.1',0),Backend);bt=threading.Thread(target=backend.serve_forever,daemon=True);bt.start()
  proxy=counter.BoundedServer(('127.0.0.1',0),counter.Proxy);proxy.accounting=counter.State('sample','t'*40)
  pt=threading.Thread(target=proxy.serve_forever,daemon=True);pt.start()
  original=http.client.HTTPSConnection
  def connection(host,timeout):
   self.assertEqual(host,'sample.blob.core.windows.net')
   return http.client.HTTPConnection('127.0.0.1',backend.server_port,timeout=timeout)
  try:
   with patch.object(counter.http.client,'HTTPSConnection',side_effect=connection):
    endpoint='http://127.0.0.1:'+str(proxy.server_port)
    def get(_):
     with urlopen(endpoint+'/container/file',timeout=10) as response:self.assertEqual(response.read(),b'abc')
    with ThreadPoolExecutor(max_workers=24) as pool:list(pool.map(get,range(48)))
    body=b'x'*(2**20+13)
    with urlopen(Request(endpoint+'/container/output',data=body,method='PUT'),timeout=10) as response:self.assertEqual(response.status,201)
    snap=proxy.accounting.snapshot();report=counter.summarize(snap['records'],snap['failed'])
    self.assertEqual(report['operations'],{'GetBlob':48,'PutBlob':1})
    self.assertEqual(report['sent_bytes'],len(body));self.assertEqual(report['received_bytes'],48*3)
    self.assertEqual(report['completed_uploads'],1)
  finally:
   proxy.shutdown();proxy.server_close();pt.join(timeout=3);backend.shutdown();backend.server_close();bt.join(timeout=3)
   while not proxy.accounting.pool.empty():proxy.accounting.pool.get().close()
  self.assertIs(http.client.HTTPSConnection,original)
 def test_real_helper_exits_and_does_not_inherit_runtime_secrets(self):
  value='DefaultEndpointsProtocol=https;AccountName=sample;AccountKey=private-test-key;EndpointSuffix=core.windows.net'
  old=object();storage=SimpleNamespace(client=old)
  with patch.dict(os.environ,{'STORAGE_CONNECTION_STRING':value,'AZURE_SECRET_PASSWORD':'private-test-secret'}):
   with counter.Accounting(storage,factory=lambda _:SimpleNamespace(close=lambda:None)) as accounting:
    with open('/proc/'+str(accounting.process.pid)+'/environ','rb') as stream:environ=stream.read()
    self.assertNotIn(b'private-test-key',environ);self.assertNotIn(b'private-test-secret',environ)
   self.assertIs(storage.client,old);self.assertEqual(os.environ['STORAGE_CONNECTION_STRING'],value)
   self.assertIsNotNone(accounting.process.poll())
   with self.assertRaises(ValueError):accounting.report()

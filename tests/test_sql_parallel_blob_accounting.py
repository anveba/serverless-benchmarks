"""Diagnostic forwarding counts real local HTTP traffic; no Azure network calls."""
import importlib.util
import json
import os
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import http.client
from threading import Thread
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.request import Request,urlopen

path=Path(__file__).resolve().parents[1]/'benchmarks/wrappers/azure/python/blob_accounting.py'
spec=importlib.util.spec_from_file_location('sebs_blob_accounting_test',path);host=importlib.util.module_from_spec(spec);spec.loader.exec_module(host)


class BlobAccountingTests(unittest.TestCase):
    def test_operations_distinguish_block_commit_and_complete_upload(self):
        self.assertEqual(host.operation('GET','/c/f'),'GetBlob')
        self.assertEqual(host.operation('HEAD','/c/f'),'GetBlobProperties')
        self.assertEqual(host.operation('PUT','/c/f?comp=block&blockid=a'),'PutBlock')
        self.assertEqual(host.operation('PUT','/c/f?comp=blocklist'),'PutBlockList')
        with self.assertRaises(ValueError):host.operation('DELETE','/c/f')

    def test_foreign_endpoint_or_unconfigured_account_cannot_be_proxied(self):
        for value in ('DefaultEndpointsProtocol=http;AccountName=sample;AccountKey=secret',
                      'DefaultEndpointsProtocol=https;AccountName=sample;AccountKey=secret;EndpointSuffix=attacker.example'):
            with self.assertRaises(ValueError):host.connection_parts(value)

    def test_http_forwarding_count_reconciliation_and_secret_restoration(self):
        class Backend(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.send_response(200);self.send_header('Content-Length','3');self.end_headers();self.wfile.write(b'abc')
            def do_PUT(self):self.rfile.read(int(self.headers['Content-Length']));self.send_response(201);self.send_header('Content-Length','0');self.end_headers()
        server=ThreadingHTTPServer(('127.0.0.1',0),Backend);thread=Thread(target=server.serve_forever,daemon=True);thread.start()
        original='DefaultEndpointsProtocol=https;AccountName=sample;AccountKey=c2VjcmV0;EndpointSuffix=core.windows.net'
        storage=SimpleNamespace(client=object());old=storage.client
        def backend(hostname,timeout):
            self.assertEqual(hostname,'sample.blob.core.windows.net')
            return http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=timeout)
        try:
            with patch.dict(os.environ,{'STORAGE_CONNECTION_STRING':original}),patch.object(host.http.client,'HTTPSConnection',side_effect=backend):
                proxy=host.BoundedServer(('127.0.0.1',0),host.Proxy);proxy.accounting=host.State('sample','t'*40)
                proxy_thread=Thread(target=proxy.serve_forever,daemon=True);proxy_thread.start()
                try:
                    endpoint='http://127.0.0.1:'+str(proxy.server_port)
                    with urlopen(endpoint+'/container/file') as response:self.assertEqual(response.read(),b'abc')
                    with urlopen(Request(endpoint+'/container/output',data=b'data',method='PUT')) as response:self.assertEqual(response.status,201)
                    snapshot=proxy.accounting.snapshot();report=host.summarize(snapshot['records'],snapshot['failed'])
                finally:
                    proxy.shutdown();proxy.server_close();proxy_thread.join(timeout=3)
                    while not proxy.accounting.pool.empty():proxy.accounting.pool.get().close()
                self.assertEqual(report['operations'],{'GetBlob':1,'PutBlob':1})
                self.assertEqual(report['completed_uploads'],1)
                self.assertEqual(report['received_bytes'],3);self.assertEqual(report['sent_bytes'],4)
                self.assertIs(storage.client,old);self.assertEqual(os.environ['STORAGE_CONNECTION_STRING'],original)
                self.assertNotIn('c2VjcmV0',json.dumps(report));self.assertNotIn('http',json.dumps(report['operations']))
        finally:server.shutdown();server.server_close();thread.join(timeout=3)

    def test_empty_or_failed_diagnostic_is_not_priced_as_zero(self):
        with patch.dict(os.environ,{'STORAGE_CONNECTION_STRING':'DefaultEndpointsProtocol=https;AccountName=sample;AccountKey=secret'}):
            counter=host.Accounting(SimpleNamespace(client=object()),factory=lambda _:None)
            with self.assertRaises(ValueError):counter.report()
            counter.records=[{'operation':'GetBlob','status':403}]
            with self.assertRaises(ValueError):counter.report()


if __name__=='__main__':unittest.main()

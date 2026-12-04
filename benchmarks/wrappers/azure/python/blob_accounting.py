"""Opt-in Blob counters in a bounded helper process; never used by baseline runs."""
from collections import Counter
import hmac,http.client,json,os,re,select,secrets,socket,subprocess,sys,time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from queue import LifoQueue,Empty
from threading import BoundedSemaphore,Lock
from types import SimpleNamespace
from urllib.parse import parse_qs,urlsplit
from urllib.request import Request,build_opener,ProxyHandler


def operation(method,target):
 comp=parse_qs(urlsplit(target).query).get('comp',[''])[0]
 if method=='GET' and not comp:return 'GetBlob'
 if method=='HEAD' and not comp:return 'GetBlobProperties'
 if method=='PUT' and comp=='block':return 'PutBlock'
 if method=='PUT' and comp=='blocklist':return 'PutBlockList'
 if method=='PUT' and not comp:return 'PutBlob'
 if method=='GET' and comp=='list':return 'ListBlobs'
 raise ValueError('Unsupported Blob operation; no request price inferred')


def connection_parts(value):
 parts=dict(item.split('=',1) for item in value.split(';') if '=' in item)
 if (not re.fullmatch('[a-z0-9]{3,24}',parts.get('AccountName','')) or not parts.get('AccountKey')
  or parts.get('EndpointSuffix','core.windows.net')!='core.windows.net' or parts.get('DefaultEndpointsProtocol')!='https' or 'BlobEndpoint' in parts):
  raise ValueError('Accounting requires an ordinary HTTPS Azure Blob account connection')
 return parts


class State:
 def __init__(self,account,token):
  self.host=account+'.blob.core.windows.net';self.token=token;self.records=[];self.failed=False
  self.lock=Lock();self.pool=LifoQueue();self.active=0;self.errors=Counter()
 def snapshot(self):
  end=time.monotonic()+5
  while time.monotonic()<end:
   with self.lock:
    if self.active==0:return {'records':list(self.records),'failed':self.failed,'error_types':dict(self.errors)}
   time.sleep(.01)
  return {'records':list(self.records),'failed':True,'error_types':dict(self.errors)|{'active_requests_at_close':self.active}}


class LimitedReader:
 def __init__(self,stream,length):self.stream=stream;self.remaining=length;self.read_bytes=0
 def read(self,size=-1):
  if not self.remaining:return b''
  data=self.stream.read(min(self.remaining,size if size>=0 else self.remaining))
  if not data:raise EOFError('Incomplete diagnostic upload')
  self.remaining-=len(data);self.read_bytes+=len(data);return data


class Proxy(BaseHTTPRequestHandler):
 protocol_version='HTTP/1.1'
 def log_message(self,*args):pass
 def do_GET(self):
  if self.path=='/__sebs_counter_report__':
   if not hmac.compare_digest(self.headers.get('X-SEBS-Counter',''),self.server.accounting.token):return self.reply(403,b'')
   return self.reply(200,json.dumps(self.server.accounting.snapshot()).encode())
  self.forward()
 def do_HEAD(self):self.forward()
 def do_PUT(self):self.forward()
 def reply(self,status,body):
  self.send_response(status);self.send_header('Content-Length',str(len(body)));self.send_header('Connection','close');self.end_headers()
  if self.command!='HEAD':self.wfile.write(body)
  self.close_connection=True
 def forward(self):
  stats=self.server.accounting;name=None;status=0;received=0;reader=None;backend=None;reusable=False
  with stats.lock:stats.active+=1
  try:
   if not self.path.startswith('/') or self.path.startswith('//'):raise ValueError('Invalid proxy target')
   name=operation(self.command,self.path)
   if self.headers.get('Transfer-Encoding'):raise ValueError('Unknown streaming request framing')
   length=int(self.headers.get('Content-Length','0'))
   if not 0<=length<=512*1024*1024:raise ValueError('Invalid request length')
   reader=LimitedReader(self.rfile,length)
   headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','connection','proxy-connection')};headers['Host']=stats.host
   try:backend=stats.pool.get_nowait()
   except Empty:backend=http.client.HTTPSConnection(stats.host,timeout=120)
   backend.request(self.command,self.path,body=reader if length else None,headers=headers)
   response=backend.getresponse();status=response.status
   self.send_response(status)
   for k,v in response.getheaders():
    if k.lower() not in ('transfer-encoding','connection'):self.send_header(k,v)
   self.send_header('Connection','close');self.end_headers()
   while True:
    data=response.read(1024*1024)
    if not data:break
    received+=len(data)
    if self.command!='HEAD':self.wfile.write(data)
   reusable=True
  except Exception as error:
   with stats.lock:stats.failed=True;stats.errors[type(error).__name__]+=1
   try:
    if not status:self.reply(502,b'')
   except Exception:pass
  finally:
   self.close_connection=True
   if backend is not None:
    if reusable:stats.pool.put(backend)
    else:backend.close()
   with stats.lock:
    stats.records.append({'operation':name,'method':self.command,'status':status,'received_bytes':received,'sent_bytes':reader.read_bytes if reader else 0})
    stats.active-=1


class BoundedServer(ThreadingHTTPServer):
 daemon_threads=True;request_queue_size=512
 def __init__(self,*args,**kwargs):self.gate=BoundedSemaphore(8);super().__init__(*args,**kwargs)
 def process_request(self,request,address):
  self.gate.acquire()
  try:super().process_request(request,address)
  except BaseException:self.gate.release();raise
 def process_request_thread(self,*args):
  try:super().process_request_thread(*args)
  finally:self.gate.release()


def summarize(records,failed,error_types=None):
 if failed or not records or any(not r['operation'] or not 200<=r['status']<300 for r in records):
  raise ValueError('Incomplete/error Blob diagnostic; counts are not valid for pricing')
 counts=Counter(r['operation'] for r in records)
 return {'scope':'Actual Blob HTTP diagnostic requests; bounded separate-process forwarding, excluded from baseline latency',
  'operations':dict(counts),'http_requests':len(records),'completed_uploads':counts['PutBlob']+counts['PutBlockList'],
  'received_bytes':sum(r['received_bytes'] for r in records),'sent_bytes':sum(r['sent_bytes'] for r in records),
  'errors':0,'automatic_query_retries':False,'counter_transport':'separate process; at most eight active HTTP handlers; streaming bodies; pooled upstream TLS'}


class Accounting:
 def __init__(self,storage,factory=None):
  self.storage=storage;self.original=os.environ.get('STORAGE_CONNECTION_STRING','');self.parts=connection_parts(self.original)
  self.records=[];self.failed=False;self.error_types={};self.token=secrets.token_urlsafe(32)
  if factory is None:
   from azure.storage.blob import BlobServiceClient
   factory=BlobServiceClient.from_connection_string
  self.factory=factory
 def __enter__(self):
  env={k:v for k,v in os.environ.items() if k!='STORAGE_CONNECTION_STRING' and not k.startswith('AZURE_SECRET_') and k!='SEBS_SERVICE_TOKEN'}
  self.process=subprocess.Popen([sys.executable,str(__file__),'--proxy-child'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,env=env)
  try:
   self.process.stdin.write(json.dumps({'account':self.parts['AccountName'],'token':self.token})+'\n');self.process.stdin.close()
   if not select.select([self.process.stdout],[],[],15)[0]:raise TimeoutError('Diagnostic helper startup')
   ready=json.loads(self.process.stdout.readline())
   if ready.get('counter_process')!=1 or type(ready.get('port')) is not int:raise ValueError('Diagnostic helper readiness invalid')
   self.server=SimpleNamespace(server_port=ready['port']);self.old_client=self.storage.client
   endpoint='http://127.0.0.1:'+str(ready['port'])
   value='DefaultEndpointsProtocol=http;AccountName='+self.parts['AccountName']+';AccountKey='+self.parts['AccountKey']+';BlobEndpoint='+endpoint
   self.storage.client=self.factory(value);os.environ['STORAGE_CONNECTION_STRING']=value
   return self
  except BaseException:
   self.stop();raise
 def stop(self):
  if self.process.poll() is None:
   self.process.terminate()
   try:self.process.wait(timeout=5)
   except subprocess.TimeoutExpired:self.process.kill();self.process.wait(timeout=5)
  self.process.stdout.close()
 def __exit__(self,*args):
  os.environ['STORAGE_CONNECTION_STRING']=self.original
  client=self.storage.client;self.storage.client=self.old_client
  try:
   client.close()
   opener=build_opener(ProxyHandler({}))
   request=Request('http://127.0.0.1:'+str(self.server.server_port)+'/__sebs_counter_report__',headers={'X-SEBS-Counter':self.token})
   with opener.open(request,timeout=15) as response:snapshot=json.load(response)
   self.records=snapshot['records'];self.failed=snapshot['failed'];self.error_types=snapshot.get('error_types',{})
  except Exception as error:self.failed=True;self.error_types={type(error).__name__:1}
  finally:self.stop()
 def report(self):return summarize(self.records,self.failed,self.error_types)


def child():
 config=json.loads(sys.stdin.readline());account=config['account'];token=config['token']
 if not re.fullmatch('[a-z0-9]{3,24}',account) or not isinstance(token,str) or len(token)<32:raise ValueError('Invalid helper configuration')
 server=BoundedServer(('127.0.0.1',0),Proxy);server.accounting=State(account,token)
 print(json.dumps({'counter_process':1,'port':server.server_port}),flush=True)
 server.serve_forever(poll_interval=.01)

if __name__=='__main__':
 if sys.argv[1:]!=['--proxy-child']:raise ValueError('Internal diagnostic helper only')
 child()

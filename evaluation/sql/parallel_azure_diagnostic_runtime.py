"""Diagnostic-only transport provenance; native SQL/package remain unchanged."""
from collections import Counter
import hashlib,json,os,re,traceback
from pathlib import Path
import parallel_azure_runtime as runtime
original=runtime.Application.execute
inspect_original=runtime.inspect
active=None
installed=False

def clean(error):
 message=str(error).splitlines()[0] if str(error) else ''
 message=re.sub(r'https?://\S+','[URL]',message)
 values=[os.environ.get('SEBS_SERVICE_TOKEN',''),os.environ.get('STORAGE_CONNECTION_STRING','')]
 values += [x.split('=',1)[1] for x in os.environ.get('STORAGE_CONNECTION_STRING','').split(';') if '=' in x]
 for value in sorted(values,key=len,reverse=True):
  if value:message=message.replace(value,'[REDACTED]')
 return message[:500]

def network():
 lines=Path('/proc/net/netstat').read_text().splitlines()
 for i in range(len(lines)-1):
  names=lines[i].split();values=lines[i+1].split()
  if names[0]=='TcpExt:' and values[0]=='TcpExt:':
   d=dict(zip(names[1:],map(int,values[1:])))
   return {n:d.get(n,0) for n in ('ListenOverflows','ListenDrops','TCPTimeouts','TCPAbortOnTimeout','TCPBacklogDrop')}
 return {}

def install():
 global installed
 if installed:return
 from handler import blob_accounting as accounting
 import importlib.util
 source=Path(__file__).with_name('parallel_azure_blob_accounting_process.py')
 spec=importlib.util.spec_from_file_location('sebs_diagnostic_process_counter',source)
 process_counter=importlib.util.module_from_spec(spec);spec.loader.exec_module(process_counter)
 accounting.Accounting=process_counter.Accounting
 enter=accounting.Accounting.__enter__
 def capture(self):
  global active
  active=self
  return enter(self)
 accounting.Accounting.__enter__=capture
 installed=True

def inspect(config,root,profile):
 return dict(inspect_original(config,root,profile),diagnostic_error_adapter_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),diagnostic_process_counter_sha256=hashlib.sha256(Path(__file__).with_name('parallel_azure_blob_accounting_process.py').read_bytes()).hexdigest())

def execute(self,payload):
 install();before=network()
 try:
  result=original(self,payload)
  result['diagnostic_transport']={'socket_counter_delta':{k:v-before.get(k,0) for k,v in network().items()},'scope':'Diagnostic transport only; no primary latency claim'}
  return result
 except Exception as error:
  print(json.dumps({'diagnostic_error_type':type(error).__name__,'message':clean(error),
   'socket_counter_delta':{k:v-before.get(k,0) for k,v in network().items()},
   'counter_failed':active.failed if active is not None else None,'proxy_error_types':getattr(active,'error_types',{}),
   'http_statuses':dict(Counter(str(r['status']) for r in active.records)) if active is not None else {},
   'frames':[{'file':Path(f.filename).name,'function':f.name,'line':f.lineno} for f in traceback.extract_tb(error.__traceback__)]}),flush=True)
  raise
runtime.Application.execute=execute
runtime.inspect=inspect
if __name__=='__main__':runtime.main()

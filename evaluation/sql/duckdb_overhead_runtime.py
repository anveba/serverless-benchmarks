"""Runtime adapter packaged alongside the same core on EC2 and Lambda."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import platform
import resource
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb_overhead_entry as app

CACHE_LOCK = threading.Lock()


def prepare_local(cache_root=None):
    """Unmeasured preparation. Never treat a cache-miss invocation as warm SQL."""
    started = time.perf_counter()
    base = Path(app.__file__).parent
    raw = (base / 'manifest.json').read_bytes(); manifest = json.loads(raw)
    root = Path(cache_root or '/tmp/sebs-overhead-data'); marker = root / 'verified-manifest.json'
    identity = hashlib.sha256(raw).hexdigest()
    with CACHE_LOCK:
        hit = (marker.exists() and json.loads(marker.read_text()).get('manifest_sha256') == identity
               and all(Path(item['path']).is_file() and Path(item['path']).stat().st_size == item['bytes']
                       for item in manifest['files']))
        if not hit:
            import boto3
            s3 = boto3.client('s3', region_name=manifest['region'])
            root.mkdir(parents=True, exist_ok=True)
            for item in manifest['files']:
                target = Path(item['path'])
                if root not in target.parents: raise ValueError('Cache path outside fixed data directory')
                target.parent.mkdir(parents=True, exist_ok=True)
                temporary = target.with_suffix(target.suffix + '.download')
                s3.download_file(manifest['bucket'], item['key'], str(temporary))
                digest = hashlib.sha256()
                with temporary.open('rb') as stream:
                    while block := stream.read(4 * 1024 * 1024): digest.update(block)
                if temporary.stat().st_size != item['bytes'] or digest.hexdigest() != item['sha256']:
                    raise ValueError('Downloaded input hash/size differs')
                temporary.replace(target)
            temporary = marker.with_suffix('.tmp')
            temporary.write_text(json.dumps({'manifest_sha256': identity})); temporary.replace(marker)
    return {'cache_hit': hit, 'preparation_s': time.perf_counter() - started,
            'verified_files': len(manifest['files']), 'manifest_sha256': identity}


def hardware():
    def read_text(path):
        try:return Path(path).read_text().strip()
        except OSError:return None
    info=read_text('/proc/cpuinfo') or ''
    processors=[]
    for block in info.split('\n\n'):
        fields={k.strip():v.strip() for line in block.splitlines() if ':' in line for k,v in [line.split(':',1)]}
        if 'processor' in fields:
            processors.append({k:fields.get(k) for k in ('processor','vendor_id','cpu family','model','stepping','microcode','physical id','core id','siblings','cpu cores','model name')})
    model=next((p['model name'] for p in processors if p['model name']),None)
    flags=next((line.split(':',1)[1].split() for line in info.splitlines() if line.startswith('flags')),[])
    features=[f for f in flags if f in ('avx','avx2','avx512f','sse4_2')]
    try:affinity=sorted(os.sched_getaffinity(0))
    except (AttributeError,OSError):affinity=None
    topology=[]
    for path in sorted(Path('/sys/devices/system/cpu').glob('cpu[0-9]*')):
        number=int(path.name[3:])
        if affinity is not None and number not in affinity:continue
        topology.append({'cpu':number,**{key:read_text(path/'topology'/key) for key in (
            'physical_package_id','core_id','thread_siblings_list','core_siblings_list')}})
    return {'cpu_model':model,'selected_cpu_features':features,'affinity':affinity,
            'proc_processors':processors,'guest_topology':topology,
            'scope':'Exposed guest topology; Lambda physical host placement remains unknown'}


def runtime():
    import duckdb
    import boto3
    base = Path(app.__file__).parent
    result = {'python': sys.version, 'duckdb': duckdb.__version__, 'boto3': boto3.__version__,
        'architecture': platform.machine(), 'kernel': platform.release(), 'visible_cpus': os.cpu_count(),
        'source_sha256': {n: hashlib.sha256((base / n).read_bytes()).hexdigest()
                          for n in ('duckdb_overhead_runner.py', 'duckdb_overhead_entry.py', 'queries.py')},
        'manifest_sha256': hashlib.sha256((base / 'manifest.json').read_bytes()).hexdigest()}
    for name in ('cpu.max', 'cpu.stat', 'memory.max', 'memory.events'):
        path = Path('/sys/fs/cgroup') / name
        result[name] = path.read_text().strip() if path.exists() else None
    result['lambda_memory_mib'] = os.environ.get('AWS_LAMBDA_FUNCTION_MEMORY_SIZE')
    result['adapter_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    result['hardware'] = hardware()
    if (base/'calibration.so').exists():
        result['native_files']={name:hashlib.sha256((base/name).read_bytes()).hexdigest() for name in (
            'calibration.so','native-calibration.json','duckdb_overhead_native_runtime.py')}
    result['execution_environment_id'] = app.ENVIRONMENT_ID
    return result


def counter_capabilities():
    """Probe only this calling thread; no SQL or host-wide counting."""
    import ctypes
    import errno
    import fcntl
    import struct
    def text(path):
        try:return Path(path).read_text().strip()
        except OSError:return None
    result={'scope':'Own calling thread, user mode only. Tiny Python-loop counts establish availability, not comparable performance.',
            'perf_event_paranoid':text('/proc/sys/kernel/perf_event_paranoid'),
            'events':{},'benchmark_queries':0}
    if platform.system()!='Linux' or platform.machine() not in ('x86_64','AMD64'):
        result['unsupported_architecture']=True;return result
    # Linux x86-64 perf_event_open syscall 298, PERF_ATTR_SIZE_VER0 = 64.
    libc=ctypes.CDLL(None,use_errno=True);libc.syscall.restype=ctypes.c_long
    for name,event_type,event_config in (('cycles',0,0),('instructions',0,1),('task_clock',1,1)):
        descriptor=None
        try:
            flags=(1<<0)|(1<<5)|(1<<6)  # disabled, exclude_kernel, exclude_hv
            attr=struct.pack('=IIQQQQQIIQ',event_type,64,event_config,0,0,3,flags,0,0,0)
            buffer=ctypes.create_string_buffer(attr)
            descriptor=int(libc.syscall(ctypes.c_long(298),ctypes.byref(buffer),ctypes.c_long(0),
                ctypes.c_long(-1),ctypes.c_long(-1),ctypes.c_long(8)))  # CLOEXEC
            if descriptor<0:
                number=ctypes.get_errno();descriptor=None
                raise OSError(number,os.strerror(number))
            fcntl.ioctl(descriptor,0x2403,0)  # RESET
            fcntl.ioctl(descriptor,0x2400,0)  # ENABLE
            checksum=sum(i*i for i in range(5000))
            fcntl.ioctl(descriptor,0x2401,0)  # DISABLE
            raw=os.read(descriptor,24)
            if len(raw)!=24:raise OSError(errno.EIO,'Unexpected performance-counter record size')
            count,enabled,running=struct.unpack('=QQQ',raw)
            result['events'][name]={'opened':True,'usable':running>0 and count>0,'count':count,
                'time_enabled_ns':enabled,'time_running_ns':running,'probe_checksum':checksum}
        except OSError as error:
            result['events'][name]={'opened':descriptor is not None,'usable':False,
                'errno':error.errno,'error':errno.errorcode.get(error.errno,str(error.errno))}
        finally:
            if descriptor is not None:os.close(descriptor)
    result['hardware_counters_usable']=all(result['events'][name]['usable'] for name in ('cycles','instructions'))
    return result



def handler(event, context):
    if isinstance(event,dict) and str(event.get('query','')).startswith('native_'):
        from duckdb_overhead_native_runtime import execute
        start=time.perf_counter()
        with app.LOCK:
            cold=not app.SEEN;app.SEEN=True
        result=execute(event)
        result['environment']={'id':app.ENVIRONMENT_ID,'first_request':cold}
        result['app_handler_s']=time.perf_counter()-start
        return result
    if isinstance(event,dict) and event=={'query':'capabilities'}:
        return {'query':'capabilities','result':{'ok':True},'runtime':runtime(),'capabilities':counter_capabilities()}
    if isinstance(event, dict) and event == {'query': 'preload'}:
        return {'query': 'preload', 'result': {'ok': True}, 'preparation': prepare_local(), 'runtime': runtime()}
    preparation = None
    if isinstance(event, dict) and event.get('mode') in ('local','materialized') and event.get('query') != 'noop':
        preparation = prepare_local()
    start = time.perf_counter(); before = resource.getrusage(resource.RUSAGE_SELF)
    result = app.handler(event, context)
    after = resource.getrusage(resource.RUSAGE_SELF)
    result['wrapper'] = {'wall_s': time.perf_counter() - start,
                         'user_cpu_s': after.ru_utime - before.ru_utime,
                         'system_cpu_s': after.ru_stime - before.ru_stime,
                         'process_peak_rss_kib': after.ru_maxrss}
    if preparation is not None: result['preparation'] = preparation
    if event.get('query') == 'noop': result['runtime'] = runtime()
    return result


def serve():
    import boto3
    config = json.loads(Path('/opt/sebs-overhead/config.json').read_text())
    token = boto3.client('secretsmanager', region_name=config['region']).get_secret_value(
        SecretId=config['secret_id'])['SecretString']
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def authorized(self):
            return hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + token)
        def respond(self, code, body):
            begin = time.perf_counter(); data = json.dumps(body).encode()
            elapsed = time.perf_counter() - begin
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.send_header('X-SeBS-Serialization-Seconds', str(elapsed))
            self.end_headers(); self.wfile.write(data)
        def do_GET(self):
            if not self.authorized(): self.respond(403, {'error': 'Forbidden'}); return
            if self.path != '/health': self.respond(404, {'error': 'Not found'}); return
            self.respond(200, {'status': 'ok', 'runtime': runtime(), 'benchmark_queries': 0})
        def do_POST(self):
            if not self.authorized(): self.respond(403, {'error': 'Forbidden'}); return
            if self.path != '/query': self.respond(404, {'error': 'Not found'}); return
            try:
                size = int(self.headers.get('Content-Length', '0'))
                if not 0 < size <= 4096: raise ValueError('Invalid body length')
                event = json.loads(self.rfile.read(size))
                output = handler(event, None)
            except Exception as error:
                # DuckDB exception text can contain storage credentials. Keep only its class.
                print('Diagnostic request failed:', type(error).__name__, flush=True)
                self.respond(500, {'error_type': type(error).__name__}); return
            self.respond(200, output)
    print('Diagnostic service listening on private-network port 8080; no SQL executed.', flush=True)
    ThreadingHTTPServer(('0.0.0.0', 8080), Handler).serve_forever()


if __name__ == '__main__': serve()

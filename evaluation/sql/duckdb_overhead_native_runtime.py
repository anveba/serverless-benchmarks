"""Single-thread native calibrations; no DuckDB execution, file reads, or library loading inside timed work."""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import resource
import time

CASES=('native_arithmetic','native_division','native_chase_32k','native_chase_1m','native_chase_64m')
ARITHMETIC_STEPS=50000000
DIVISION_STEPS=10000000
CHASE_STEPS=2000000
SEED=123456789


def library(base=None):
    base=Path(base or Path(__file__).parent)
    metadata=json.loads((base/'native-calibration.json').read_text())
    path=base/'calibration.so';sha=hashlib.sha256(path.read_bytes()).hexdigest()
    if sha!=metadata['library_sha256']:raise ValueError('Native calibration library changed')
    lib=ctypes.CDLL(str(path.resolve()))
    pointer=ctypes.POINTER(ctypes.c_uint64)
    for name,args in {'sebs_arithmetic':[ctypes.c_uint64]*2,'sebs_division':[ctypes.c_uint64]*3,
        'sebs_fill':[pointer,ctypes.c_uint64],'sebs_chase':[pointer,ctypes.c_uint64,ctypes.c_uint64,ctypes.c_uint64]}.items():
        fn=getattr(lib,name);fn.argtypes=args;fn.restype=ctypes.c_uint64
    return lib,sha


def perform(query,lib):
    if query=='native_arithmetic':return lambda:lib.sebs_arithmetic(ARITHMETIC_STEPS,SEED),ARITHMETIC_STEPS,0
    if query=='native_division':return lambda:lib.sebs_division(DIVISION_STEPS,SEED,97),DIVISION_STEPS,0
    size={'native_chase_32k':32*1024,'native_chase_1m':1024*1024,'native_chase_64m':64*1024*1024}.get(query)
    if size is None:raise ValueError('Unknown fixed native calibration')
    count=size//8;data=(ctypes.c_uint64*count)()
    if lib.sebs_fill(data,count)!=count:raise ValueError('Native memory preparation failed')
    return lambda:lib.sebs_chase(data,count,CHASE_STEPS,7),CHASE_STEPS,size


def execute(event,base=None):
    if not isinstance(event,dict) or set(event)-{'query','profile','mode','threads'}:raise ValueError('Unsupported native request')
    if event.get('query') not in CASES or event.get('mode')!='native' or event.get('profile') is not False or type(event.get('threads')) is not int or event['threads']!=1:
        raise ValueError('Native calibration requires a fixed case, one thread and profiling off')
    start=time.perf_counter();lib,sha=library(base);work,steps,size=perform(event['query'],lib)
    setup_s=time.perf_counter()-start
    before=resource.getrusage(resource.RUSAGE_SELF);begin=time.perf_counter()
    value=int(work());wall=time.perf_counter()-begin;after=resource.getrusage(resource.RUSAGE_SELF)
    return {'query':event['query'],'result':{'checksum':value},
        'configuration':{'mode':'native','threads':1,'profile':False,'library_sha256':sha,'steps':steps,'working_set_bytes':size,'files':{name:hashlib.sha256((Path(base or Path(__file__).parent)/name).read_bytes()).hexdigest()
            for name in ('calibration.so','native-calibration.json','duckdb_overhead_native_runtime.py')}},
        'measurement':{'setup_s':setup_s,'native_s':wall,'user_cpu_s':after.ru_utime-before.ru_utime,
                       'system_cpu_s':after.ru_stime-before.ru_stime},
        'resources':{key:getattr(after,field)-getattr(before,field) for key,field in (
            ('input_blocks','ru_inblock'),('output_blocks','ru_oublock'),('major_faults','ru_majflt'),
            ('voluntary_switches','ru_nvcsw'),('involuntary_switches','ru_nivcsw'))},
        'affinity':sorted(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None}

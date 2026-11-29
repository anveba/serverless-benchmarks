"""Build and verify a generic, dependency-free calibration library locally; never calls AWS."""
import argparse
import ctypes
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess

FLAGS=['-O2','-shared','-fPIC','-nostdlib','-ffreestanding','-fno-builtin',
       '-fno-tree-vectorize','-fno-tree-slp-vectorize','-fno-unroll-loops',
       '-fno-stack-protector','-march=x86-64','-mtune=generic','-Wl,--build-id=none']
MASK=(1<<64)-1


def checksum(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def bind(path):
    lib=ctypes.CDLL(str(path.resolve()))
    pointer=ctypes.POINTER(ctypes.c_uint64)
    signatures={'sebs_arithmetic':[ctypes.c_uint64]*2,'sebs_division':[ctypes.c_uint64]*3,
                'sebs_fill':[pointer,ctypes.c_uint64],
                'sebs_chase':[pointer,ctypes.c_uint64,ctypes.c_uint64,ctypes.c_uint64]}
    for name,args in signatures.items():
        function=getattr(lib,name);function.argtypes=args;function.restype=ctypes.c_uint64
    return lib


def arithmetic_reference(steps,seed):
    x=seed
    for _ in range(steps):
        x=(x*6364136223846793005+1442695040888963407)&MASK;x^=x>>29
    return x


def division_reference(steps,seed,divisor):
    if divisor==0:return 0
    x=seed
    for i in range(steps):x=(x//divisor+((i^seed)*6364136223846793005))&MASK
    return x


def chase_reference(count,steps,start):
    # Compose affine maps by exponentiation, independent of the C pointer loop.
    modulus=count;a=1664525%modulus;c=1013904223%modulus;x=start%modulus
    while steps:
        if steps&1:x=(a*x+c)%modulus
        c=(a*c+c)%modulus;a=(a*a)%modulus;steps>>=1
    return x


def verify(path):
    lib=bind(path);cases=0
    for steps in (0,1,17,1024):
        for seed in (0,123456789,MASK):
            assert lib.sebs_arithmetic(steps,seed)==arithmetic_reference(steps,seed)
            for divisor in (0,3,97):
                assert lib.sebs_division(steps,seed,divisor)==division_reference(steps,seed,divisor)
                cases+=1
            cases+=1
    for count in (1,16,4096):
        data=(ctypes.c_uint64*count)();assert lib.sebs_fill(data,count)==count
        for steps in (0,1,17,10003):
            assert lib.sebs_chase(data,count,steps,7)==chase_reference(count,steps,7);cases+=1
    return {'independent_reference_checks':cases,'state':'passed'}


def build(state_dir,output_dir):
    if output_dir.exists():raise ValueError('Output directory exists; preserve it and choose a new directory')
    original=json.loads((state_dir/'build/build-status.json').read_text())
    image=original['base_image_id']
    if not image.startswith('sha256:'):raise ValueError('Pinned original build image required')
    source=Path(__file__).with_name('duckdb_overhead_native.c')
    output_dir.mkdir(parents=True);shutil.copyfile(source,output_dir/source.name)
    command='gcc '+shlex.join(FLAGS)+' -o /work/calibration.so /work/'+source.name
    shell='set -euo pipefail\ndnf install -y gcc binutils\ngcc --version > /work/compiler.txt\n'+command+'\nreadelf -d /work/calibration.so > /work/dynamic.txt\nobjdump -d /work/calibration.so > /work/disassembly.txt\nchown '+str(os.getuid())+':'+str(os.getgid())+' /work/calibration.so /work/compiler.txt /work/dynamic.txt /work/disassembly.txt\n'
    request={'state':'building','started_at':datetime.now(timezone.utc).isoformat(),'image':image,
             'flags':FLAGS,'source_sha256':checksum(source),'no_aws_calls':True}
    (output_dir/'build-status.json').write_text(json.dumps(request,indent=2)+'\n')
    try:
        # No host environment/credentials forwarded; package installation stays in this disposable container.
        subprocess.run(['docker','run','--rm','--platform','linux/amd64','--entrypoint','/bin/bash',
            '--mount','type=bind,src='+str(output_dir.resolve())+',dst=/work',image,'-lc',shell],check=True)
        if '(NEEDED)' in (output_dir/'dynamic.txt').read_text():raise ValueError('Calibration unexpectedly depends on a dynamic library')
        result=verify(output_dir/'calibration.so')
        request.update(state='complete',library_sha256=checksum(output_dir/'calibration.so'),
            smoke=result,compiler=(output_dir/'compiler.txt').read_text(),
            scope='Local build/smoke only. Generic fixed native code, no DuckDB, libc calls or cloud benchmark.')
        print('NATIVE_CALIBRATION_READY',result)
        print('Library SHA256:',request['library_sha256'])
        print('Saved:',output_dir,'; no AWS calls or deployments.')
    except BaseException as error:
        request.update(state='failed',error_type=type(error).__name__);raise
    finally:(output_dir/'build-status.json').write_text(json.dumps(request,indent=2)+'\n')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir',type=Path,default=Path('results/sql-aws-overhead'))
    parser.add_argument('--output-dir',type=Path,default=Path('results/sql-aws-overhead/native-build-01'))
    args=parser.parse_args();build(args.state_dir,args.output_dir)


if __name__=='__main__':main()

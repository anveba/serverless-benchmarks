import ast
import ctypes
import errno
import importlib.util
import io
import json
import tempfile
from pathlib import Path
import struct
import sys
import types
import unittest
from unittest.mock import Mock,patch

ROOT=Path(__file__).resolve().parents[1]
if not (ROOT/'evaluation/sql').is_dir():ROOT=Path.cwd()


def load_runtime():
    path=Path(__file__).with_name('duckdb_overhead_runtime.py')
    if not path.exists():path=ROOT/'evaluation/sql/duckdb_overhead_runtime.py'
    spec=importlib.util.spec_from_file_location('capability_runtime_fixture',path)
    module=importlib.util.module_from_spec(spec)
    app=types.SimpleNamespace(__file__=str(path),ENVIRONMENT_ID='fixture',handler=Mock())
    with patch.dict(sys.modules,{'duckdb_overhead_entry':app}):spec.loader.exec_module(module)
    return module,app


class CapabilityTests(unittest.TestCase):
    def test_denied_events_are_recorded_without_sql_privilege_changes_or_fake_counts(self):
        runtime,app=load_runtime();lib=Mock()
        def denied(*args):ctypes.set_errno(errno.EPERM);return -1
        lib.syscall.side_effect=denied
        with patch('ctypes.CDLL',return_value=lib),patch.object(runtime.platform,'system',return_value='Linux'),\
             patch.object(runtime.platform,'machine',return_value='x86_64'),patch.object(runtime.os,'close') as close:
            result=runtime.counter_capabilities()
        self.assertFalse(result['hardware_counters_usable']);self.assertEqual(result['benchmark_queries'],0)
        self.assertTrue(all(v['error']=='EPERM' and 'count' not in v for v in result['events'].values()))
        app.handler.assert_not_called();close.assert_not_called()

    def test_usable_events_have_running_time_and_every_descriptor_is_closed(self):
        runtime,app=load_runtime();lib=Mock();lib.syscall.side_effect=[10,11,12]
        with patch('ctypes.CDLL',return_value=lib),patch.object(runtime.platform,'system',return_value='Linux'),\
             patch.object(runtime.platform,'machine',return_value='x86_64'),patch('fcntl.ioctl') as ioctl,\
             patch.object(runtime.os,'read',return_value=struct.pack('=QQQ',1000,2000,2000)),\
             patch.object(runtime.os,'close') as close:
            result=runtime.counter_capabilities()
        self.assertTrue(result['hardware_counters_usable']);self.assertEqual(close.call_count,3)
        self.assertEqual(ioctl.call_count,9)
        buffer=lib.syscall.call_args_list[0].args[1]._obj
        fields=struct.unpack('=IIQQQQQIIQ',buffer.raw[:64])
        self.assertEqual(fields[:3],(0,64,0));self.assertEqual(fields[5],3)
        self.assertEqual(fields[6],(1<<0)|(1<<5)|(1<<6))
        app.handler.assert_not_called()

    def test_zero_running_time_does_not_count_as_hardware_availability(self):
        runtime,app=load_runtime();lib=Mock();lib.syscall.return_value=10
        with patch('ctypes.CDLL',return_value=lib),patch.object(runtime.platform,'system',return_value='Linux'),\
             patch.object(runtime.platform,'machine',return_value='x86_64'),patch('fcntl.ioctl'),\
             patch.object(runtime.os,'read',return_value=struct.pack('=QQQ',0,2000,0)),patch.object(runtime.os,'close'):
            result=runtime.counter_capabilities()
        self.assertFalse(result['hardware_counters_usable'])

    def test_probe_request_bypasses_application_and_unknown_architecture_has_no_syscall(self):
        runtime,app=load_runtime()
        with patch.object(runtime,'runtime',return_value={}),patch.object(runtime.platform,'machine',return_value='aarch64'),\
             patch('ctypes.CDLL') as libc:
            result=runtime.handler({'query':'capabilities'},None)
        self.assertTrue(result['result']['ok']);self.assertTrue(result['capabilities']['unsupported_architecture'])
        app.handler.assert_not_called();libc.assert_not_called()

    def test_collect_passes_python_through_the_real_ssm_wrapper(self):
        from evaluation.sql import duckdb_overhead_capabilities as control
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            control.save(folder/'readiness/latest.json',{'all_ready':True})
            control.save(folder/'build/build-status.json',{'sources':{},'manifest_sha256':'manifest'})
            control.save(folder/'deployment-artifact.json',{'sha256':'a'*64,'adapter_sha256':'adapter'})
            s3=Mock();ssm=Mock()
            s3.get_object.side_effect=lambda **kwargs:{'Body':io.BytesIO(json.dumps({'capabilities':{'hardware_counters_usable':False}}).encode())}
            ssm.send_command.return_value={'Command':{'CommandId':'fixture-command'}}
            ssm.get_command_invocation.return_value={'Status':'Success','StandardOutputContent':'','StandardErrorContent':''}
            stack={'StackStatus':'UPDATE_COMPLETE','Outputs':[{'OutputKey':'DriverId','OutputValue':'driver'}]}
            with patch.object(control,'context',return_value=({'region':'us-east-1','bucket':'bucket'},Mock(),s3)),\
                 patch.object(control,'stack_info',return_value=stack),patch('boto3.client',return_value=ssm):
                control.collect(folder)
            script=ssm.send_command.call_args.kwargs['Parameters']['commands'][0]
            self.assertTrue(script.startswith("/opt/sebs-overhead/control/bin/python - <<'DIAGNOSTIC_CONTROL'"))
            program=script.split('\n',1)[1].rsplit('\nDIAGNOSTIC_CONTROL',1)[0]
            ast.parse(program)
            self.assertNotIn('SEBS_COUNTER_CAPABILITIES',program)
            self.assertEqual(s3.get_object.call_count,2)
            self.assertEqual(len(list((folder/'counter-capabilities').glob('*/summary.json'))),1)

    def test_guest_program_parses_and_disables_sdk_retries(self):
        from evaluation.sql import duckdb_overhead_capabilities as control
        program=control.PROBE.replace('__EXPECTED__',repr({}))
        ast.parse(program)
        self.assertIn("'total_max_attempts':1",program)
        self.assertNotIn('update_function',program)
        self.assertNotIn('execute(',program)


if __name__=='__main__':unittest.main()

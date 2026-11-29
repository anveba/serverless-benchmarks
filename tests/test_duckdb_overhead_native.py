import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
if not (ROOT/'evaluation/sql').is_dir():ROOT=Path.cwd()
try:
    from evaluation.sql import duckdb_overhead_native_build as native
except ImportError:
    spec=importlib.util.spec_from_file_location('native_build',Path(__file__).with_name('duckdb_overhead_native_build.py'))
    native=importlib.util.module_from_spec(spec);spec.loader.exec_module(native)


@unittest.skipUnless(shutil.which('cc'),'C compiler required for offline calibration checks')
class NativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary=tempfile.TemporaryDirectory();cls.library=Path(cls.temporary.name)/'calibration.so'
        cls.source=Path(native.__file__).with_name('duckdb_overhead_native.c')
        subprocess.run(['cc',*native.FLAGS,'-o',str(cls.library),str(cls.source)],check=True)
    @classmethod
    def tearDownClass(cls):cls.temporary.cleanup()

    def test_native_operations_match_independent_references(self):
        self.assertEqual(native.verify(self.library),{'independent_reference_checks':60,'state':'passed'})

    def test_pointer_setup_forms_a_complete_cycle(self):
        import ctypes
        lib=native.bind(self.library);n=4096;data=(ctypes.c_uint64*n)()
        self.assertEqual(lib.sebs_fill(data,n),n)
        visited=set();position=0
        for _ in range(n):
            self.assertNotIn(position,visited);visited.add(position);position=data[position]
        self.assertEqual(position,0);self.assertEqual(len(visited),n)

    def test_native_runtime_records_identity_and_validated_work_without_duckdb(self):
        import ctypes,importlib.util
        helper=Path(native.__file__).with_name('duckdb_overhead_native_runtime.py')
        if not helper.exists():helper=Path(__file__).with_name('duckdb_overhead_native_runtime.py')
        spec=importlib.util.spec_from_file_location('native_runtime_fixture',helper)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);shutil.copy2(self.library,root/'calibration.so');shutil.copy2(helper,root/helper.name)
            (root/'native-calibration.json').write_text(json.dumps({'library_sha256':native.checksum(self.library)}))
            # A real native pointer loop, independent affine reference, no files read inside that loop.
            result=module.execute({'query':'native_chase_32k','mode':'native','threads':1,'profile':False},root)
            self.assertEqual(result['result']['checksum'],native.chase_reference(4096,2000000,7))
            self.assertEqual(result['configuration']['steps'],2000000)
            self.assertEqual(result['configuration']['working_set_bytes'],32768)
            self.assertGreater(result['measurement']['native_s'],0)
            self.assertEqual(result['resources']['input_blocks'],0)
            self.assertEqual(set(result['configuration']['files']),{'calibration.so','native-calibration.json',helper.name})
            (root/'calibration.so').write_bytes(b'corrupted')
            with self.assertRaisesRegex(ValueError,'library changed'):
                module.execute({'query':'native_arithmetic','mode':'native','threads':1,'profile':False},root)

    def test_build_refuses_existing_output_before_starting_docker(self):
        with tempfile.TemporaryDirectory() as temp,patch.object(native.subprocess,'run') as run:
            with self.assertRaisesRegex(ValueError,'Output directory exists'):native.build(Path('/unused'),Path(temp))
            run.assert_not_called()

    def test_docker_build_records_pinned_image_hash_and_verifies_the_binary(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'build').mkdir();output=root/'native-build'
            (root/'build/build-status.json').write_text(json.dumps({'base_image_id':'sha256:'+'a'*64}))
            original=native.subprocess.run
            def docker(command,**kwargs):
                self.assertEqual(command[0:3],['docker','run','--rm'])
                self.assertIn('sha256:'+'a'*64,command)
                self.assertNotIn('--env',command)
                original(['cc',*native.FLAGS,'-o',str(output/'calibration.so'),str(output/'duckdb_overhead_native.c')],check=True)
                (output/'compiler.txt').write_text('offline fixture compiler')
                (output/'dynamic.txt').write_text('No NEEDED entries')
                (output/'disassembly.txt').write_text('fixture')
            with patch.object(native.subprocess,'run',side_effect=docker):native.build(root,output)
            state=json.loads((output/'build-status.json').read_text())
            self.assertEqual(state['state'],'complete');self.assertEqual(state['library_sha256'],native.checksum(output/'calibration.so'))
            self.assertTrue(state['no_aws_calls'])


if __name__=='__main__':unittest.main()

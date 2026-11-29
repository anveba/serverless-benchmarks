import ast
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

ROOT=Path(__file__).resolve().parents[1]
if not (ROOT/'benchmarks').is_dir():ROOT=Path.cwd()
sys.path.insert(0,str(ROOT))


def load(name):
    path=ROOT/'evaluation/sql'/(name+'.py')
    if not path.exists():path=Path(__file__).with_name(name+'.py')
    spec=importlib.util.spec_from_file_location('evaluation.sql.'+name,path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module


refresh=load('duckdb_overhead_refresh')


class RefreshTests(unittest.TestCase):
    def adapter(self, package):
        fake=types.SimpleNamespace(__file__=str(package/'entry.py'),ENVIRONMENT_ID='environment',handler=Mock(return_value={}))
        path=Path(refresh.__file__).with_name('duckdb_overhead_runtime.py')
        spec=importlib.util.spec_from_file_location('runtime_fixture',path)
        module=importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules,{'duckdb_overhead_entry':fake}):spec.loader.exec_module(module)
        return module,fake

    def test_revision_changes_only_adapter_bytes(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);before=root/'before.zip';after=root/'after.zip';adapter=root/'adapter.py'
            values={'duckdb_overhead_runtime.py':b'old adapter','queries.py':b'frozen sql',
                    'duckdb.so':b'unchanged native wheel','manifest.json':b'frozen data'}
            with ZipFile(before,'w') as z:
                for name,data in values.items():z.writestr(name,data)
            adapter.write_bytes(b'new adapter')
            refresh.revised_zip(before,after,adapter,{'queries.py':hashlib.sha256(b'frozen sql').hexdigest()})
            with ZipFile(after) as z:
                for name,data in values.items():
                    self.assertEqual(z.read(name),b'new adapter' if name=='duckdb_overhead_runtime.py' else data)
            with self.assertRaisesRegex(ValueError,'Core source'):
                refresh.revised_zip(before,root/'bad.zip',adapter,{'queries.py':'wrong'})

    def test_thread_revision_preserves_sql_native_wheels_and_manifest(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);before=root/'old.zip';after=root/'new.zip'
            values={'duckdb_overhead_runner.py':b'old runner','duckdb_overhead_entry.py':b'old entry',
                    'duckdb_overhead_runtime.py':b'old adapter','queries.py':b'frozen SQL',
                    'native.so':b'frozen wheel','manifest.json':b'frozen inputs'}
            with ZipFile(before,'w') as z:
                for name,value in values.items():z.writestr(name,value)
            replacements={}
            for name in ('duckdb_overhead_runner.py','duckdb_overhead_entry.py','duckdb_overhead_runtime.py'):
                path=root/name;path.write_bytes(('new '+name).encode());replacements[name]=path
            sources={name:hashlib.sha256(values[name]).hexdigest() for name in ('duckdb_overhead_runner.py','duckdb_overhead_entry.py','queries.py')}
            refresh.revised_zip(before,after,replacements['duckdb_overhead_runtime.py'],sources,replacements)
            with ZipFile(after) as z:
                self.assertEqual(set(z.namelist()),set(values))
                for name,value in values.items():
                    self.assertEqual(z.read(name),replacements[name].read_bytes() if name in replacements else value)
            with self.assertRaisesRegex(ValueError,'Only diagnostic'):
                refresh.revised_zip(before,root/'bad.zip',replacements['duckdb_overhead_runtime.py'],sources,{'queries.py':root/'queries.py'})

    def test_exposed_topology_is_recorded_without_claiming_physical_host_layout(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter,fake=self.adapter(Path(temp))
            data=adapter.hardware()
            self.assertIn('affinity',data)
            self.assertIn('guest_topology',data)
            self.assertIn('physical host placement remains unknown',data['scope'])
            fake.handler.assert_not_called()

    def test_native_revision_adds_only_recorded_files_and_guest_accepts_new_binary(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);package=root/'package';package.mkdir()
            originals={'queries.py':b'fixed SQL','duckdb_overhead_runner.py':b'fixed runner',
                       'duckdb_overhead_entry.py':b'fixed entry','duckdb_overhead_runtime.py':b'old adapter',
                       'manifest.json':b'fixed inputs','duckdb.so':b'frozen wheel'}
            for name,value in originals.items():(package/name).write_bytes(value)
            values={'calibration.so':b'new binary','native-calibration.json':b'{}',
                    'duckdb_overhead_native_runtime.py':b'VALUE=1',
                    'duckdb_overhead_runtime.py':b'VALUE=2'}
            replacement_paths={}
            for name,value in values.items():
                path=root/('new-'+name);path.write_bytes(value);replacement_paths[name]=path
            sources={name:hashlib.sha256(originals[name]).hexdigest() for name in ('queries.py','duckdb_overhead_runner.py','duckdb_overhead_entry.py')}
            archive=root/'old.zip';new=root/'new.zip'
            with ZipFile(archive,'w') as z:
                for name,value in originals.items():z.writestr(name,value)
            refresh.revised_zip(archive,new,replacement_paths['duckdb_overhead_runtime.py'],sources,replacement_paths)
            with ZipFile(new) as z:
                self.assertEqual(z.read('duckdb.so'),originals['duckdb.so'])
                self.assertEqual(z.read('queries.py'),originals['queries.py'])
                for name,value in values.items():self.assertEqual(z.read(name),value)
            request={'sources':sources,'before_sources':sources,'manifest_sha256':hashlib.sha256(originals['manifest.json']).hexdigest(),
                     'before_adapter':hashlib.sha256(originals['duckdb_overhead_runtime.py']).hexdigest(),
                     'after_adapter':hashlib.sha256(values['duckdb_overhead_runtime.py']).hexdigest(),
                     'replacement_keys':{name:name for name in values},'replacement_hashes':{name:hashlib.sha256(value).hexdigest() for name,value in values.items()}}
            (root/'config.json').write_text(json.dumps({'role':'driver','region':'us-east-1','bucket':'bucket'}))
            program=refresh.APPLY.replace('__REQUEST__',repr(request)).replace('/opt/sebs-overhead',temp)
            client=Mock();client.download_file.side_effect=lambda bucket,key,path:Path(path).write_bytes(values[key])
            with patch('boto3.client',return_value=client):exec(program,{})
            for name,value in values.items():self.assertEqual((package/name).read_bytes(),value)

    def test_cpu_family_model_and_stepping_are_preserved_as_guest_reported_values(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter,fake=self.adapter(Path(temp))
            original=Path.read_text
            cpuinfo='processor : 0\nvendor_id : GenuineIntel\ncpu family : 6\nmodel : 85\nstepping : 7\nmicrocode : 0x1234\nmodel name : Generic virtual CPU\nflags : avx avx2 hypervisor\n'
            def read(path,*args,**kwargs):
                return cpuinfo if str(path)=='/proc/cpuinfo' else original(path,*args,**kwargs)
            with patch.object(Path,'read_text',autospec=True,side_effect=read):
                info=adapter.hardware()
            row=info['proc_processors'][0]
            self.assertEqual({k:row[k] for k in ('vendor_id','cpu family','model','stepping','microcode')},
                             {'vendor_id':'GenuineIntel','cpu family':'6','model':'85','stepping':'7','microcode':'0x1234'})
            self.assertEqual(info['cpu_model'],'Generic virtual CPU')
            self.assertIn('physical host placement remains unknown',info['scope'])
            fake.handler.assert_not_called()

    def test_preload_hashes_files_once_and_marks_cache_hit_without_redownloading(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);package=root/'package';package.mkdir();cache=root/'cache'
            data=b'parquet-fixture';target=cache/'lineitem/data.parquet'
            manifest={'region':'us-east-1','bucket':'bucket','files':[{'path':str(target),'key':'key',
                'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}]}
            (package/'manifest.json').write_text(json.dumps(manifest))
            adapter,fake=self.adapter(package);s3=Mock()
            s3.download_file.side_effect=lambda bucket,key,path:Path(path).write_bytes(data)
            with patch('boto3.client',return_value=s3):
                first=adapter.prepare_local(cache);second=adapter.prepare_local(cache)
            self.assertFalse(first['cache_hit']);self.assertTrue(second['cache_hit'])
            self.assertEqual(target.read_bytes(),data);s3.download_file.assert_called_once()
            fake.handler.assert_not_called()

    def test_corrupted_download_never_publishes_verified_cache(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);package=root/'package';package.mkdir();cache=root/'cache'
            (package/'manifest.json').write_text(json.dumps({'region':'us-east-1','bucket':'bucket',
                'files':[{'path':str(cache/'data'),'key':'key','bytes':1,'sha256':hashlib.sha256(b'x').hexdigest()}]}))
            adapter,fake=self.adapter(package);s3=Mock()
            s3.download_file.side_effect=lambda bucket,key,path:Path(path).write_bytes(b'y')
            with patch('boto3.client',return_value=s3),self.assertRaisesRegex(ValueError,'hash/size'):
                adapter.prepare_local(cache)
            self.assertFalse((cache/'verified-manifest.json').exists());fake.handler.assert_not_called()

    def test_preparation_is_outside_core_and_preload_never_executes_sql(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter,fake=self.adapter(Path(temp))
            with patch.object(adapter,'prepare_local',return_value={'cache_hit':False,'preparation_s':3}) as prepare,\
                 patch.object(adapter,'runtime',return_value={}):
                result=adapter.handler({'query':'preload'},None)
                self.assertTrue(result['result']['ok']);fake.handler.assert_not_called()
                fake.handler.return_value={'query':'q6'}
                result=adapter.handler({'query':'q6','mode':'local'},None)
                self.assertFalse(result['preparation']['cache_hit'])
                fake.handler.assert_called_once()
                self.assertEqual(prepare.call_count,2)

    def test_materialized_requests_prepare_the_same_verified_local_input_cache(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter,fake=self.adapter(Path(temp));fake.handler.return_value={'query':'q6'}
            with patch.object(adapter,'prepare_local',return_value={'cache_hit':True}) as prepare:
                result=adapter.handler({'query':'q6','mode':'materialized','threads':1,'profile':False},None)
            prepare.assert_called_once();self.assertTrue(result['preparation']['cache_hit'])
            fake.handler.assert_called_once()

    def test_apply_program_parses_and_guards_unresolved_jobs_and_unknown_sources(self):
        program=refresh.APPLY.replace('__REQUEST__',repr({'sources':{},'manifest_sha256':'hash',
            'before_adapter':'old','after_adapter':'new','adapter_key':'artifacts/new.py'}))
        ast.parse(program)
        self.assertIn("'state')!='complete'",program)
        self.assertIn('Unknown adapter',program)
        self.assertNotIn('invoke(',program)

    def test_refresh_changes_only_code_key_preserves_allocation_and_uses_existing_vm_ids(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);before=root/'old.zip'
            with ZipFile(before,'w') as z:
                z.writestr('queries.py',b'fixed sql');z.writestr('duckdb_overhead_runtime.py',b'old adapter')
                z.writestr('duckdb_overhead_runner.py',b'old runner');z.writestr('duckdb_overhead_entry.py',b'old entry')
            artifact={'path':str(before),'sha256':refresh.digest(before),'adapter_sha256':hashlib.sha256(b'old adapter').hexdigest(),
                      'key':'artifacts/old.zip','image':'pinned-image'}
            refresh.save(root/'deployment-artifact.json',artifact)
            refresh.save(root/'build/build-status.json',{'sources':{name:hashlib.sha256(value).hexdigest() for name,value in {'queries.py':b'fixed sql','duckdb_overhead_runner.py':b'old runner','duckdb_overhead_entry.py':b'old entry'}.items()},'manifest_sha256':'manifest'})
            refresh.save(root/'readiness/latest.json',{'all_ready':True})
            plan={'owner':'owner','bucket':'bucket','region':'us-east-1','function_name':'function'}
            original={'Resources':{'Function':{'Properties':{'Code':{'S3Key':artifact['key']},'MemorySize':3008}},
                                   'Server':{'Properties':{'ImageId':'unchanged-ami'}}}}
            cf=Mock();s3=Mock();ssm=Mock();lam=Mock();active={'template':original,'updated':False}
            cf.get_template.side_effect=lambda **kwargs:{'TemplateBody':json.loads(json.dumps(active['template']))}
            def update(**kwargs):active.update(template=json.loads(kwargs['TemplateBody']),updated=True)
            cf.update_stack.side_effect=update
            def configuration(**kwargs):
                revisions=list((root/'runtime-revisions').glob('*/request.json'))
                after=refresh.read(revisions[0])['after_artifact']
                sha=after['sha256'] if active['updated'] else artifact['sha256']
                return {'CodeSha256':refresh.base64.b64encode(bytes.fromhex(sha)).decode(),'MemorySize':3008,'LastUpdateStatus':'Successful'}
            lam.get_function_configuration.side_effect=configuration
            ssm.send_command.return_value={'Command':{'CommandId':'command'}}
            ssm.get_command_invocation.return_value={'Status':'Success','StandardOutputContent':'ADAPTER_READY'}
            stack={'StackId':'stack','StackStatus':'UPDATE_COMPLETE','Outputs':[
                {'OutputKey':'ServerId','OutputValue':'same-server'},{'OutputKey':'DriverId','OutputValue':'same-driver'}]}
            from evaluation.sql.duckdb_overhead_native_build import FLAGS
            native_dir=root/'native';native_dir.mkdir();(native_dir/'calibration.so').write_bytes(b'verified fixture library')
            built=refresh.read(root/'build/build-status.json');built['base_image_id']='sha256:fixture';refresh.save(root/'build/build-status.json',built)
            refresh.save(native_dir/'build-status.json',{'state':'complete','image':'sha256:fixture','flags':FLAGS,
                'source_sha256':refresh.digest(Path(refresh.__file__).with_name('duckdb_overhead_native.c')),
                'library_sha256':refresh.digest(native_dir/'calibration.so')})
            with patch.object(refresh,'context',return_value=(plan,cf,s3)),\
                 patch.object(refresh,'stack_info',return_value=stack),\
                 patch('boto3.client',side_effect=lambda service,**kwargs:lam if service=='lambda' else ssm),\
                 patch('evaluation.sql.duckdb_overhead_native_build.verify',return_value={'state':'passed'}):
                refresh.refresh(root,thread_control=True,controls=True,operators=True,native_build=native_dir,expressions=True,scan_paths=True)
            cf.update_stack.assert_called_once()
            after=json.loads(cf.update_stack.call_args.kwargs['TemplateBody'])
            after['Resources']['Function']['Properties']['Code']['S3Key']=artifact['key']
            self.assertEqual(after,original)
            self.assertEqual(ssm.send_command.call_args.kwargs['InstanceIds'],['same-server','same-driver'])
            self.assertFalse(refresh.read(root/'readiness/latest.json')['all_ready'])
            self.assertNotEqual(refresh.read(root/'deployment-artifact.json')['sha256'],artifact['sha256'])
            current=refresh.read(root/'deployment-artifact.json')
            self.assertTrue(current['thread_control'])
            self.assertTrue(current['controls'])
            self.assertTrue(current['operators'])
            self.assertTrue(current['expressions'])
            self.assertTrue(current['scan_paths'])
            self.assertEqual(current['native_calibration']['library_sha256'],refresh.digest(native_dir/'calibration.so'))
            self.assertEqual(set(current['native_calibration']['files']),{'calibration.so','native-calibration.json','duckdb_overhead_native_runtime.py'})
            self.assertEqual(current['sources']['duckdb_overhead_runner.py'],refresh.digest(Path(refresh.__file__).with_name('duckdb_overhead_runner.py')))
            self.assertEqual(current['sources']['queries.py'],hashlib.sha256(b'fixed sql').hexdigest())


if __name__=='__main__':unittest.main()

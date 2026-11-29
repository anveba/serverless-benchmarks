import ast
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT=Path(__file__).resolve().parents[1]
if not (ROOT/'benchmarks').is_dir():ROOT=Path.cwd()
sys.path.insert(0,str(ROOT))
try:
    from evaluation.sql import duckdb_overhead_replay as study
except ImportError:
    spec=importlib.util.spec_from_file_location('study',Path(__file__).with_name('duckdb_overhead_replay.py'))
    study=importlib.util.module_from_spec(spec);spec.loader.exec_module(study)


def body(case):
    result={'query':case['query'],'result':{'queries':{case['query']:[[1.0]]}},
        'configuration':{'duckdb':'2.0.0','threads':case.get('threads',2),'memory_limit':'1536MB','profile':case['profile'],
                         'mode':case['mode'],'fresh_connection':True,'external_file_cache':False},
        'measurement':{**{k:0. for k in study.STAGES},'sql_fetch_s':.1,'credentials_s':.01},
        'wrapper':{'wall_s':.2,'user_cpu_s':.1,'system_cpu_s':.01},'app_handler_s':.2,
        'environment':{'first_request':False,'id':'fixture'}}
    if case['mode'] in ('local','materialized'):result['preparation']={'cache_hit':True}
    if 'threads' in case:result['measurement'].update(sql_user_cpu_s=.12,sql_system_cpu_s=.01)
    return result


class ReplayTests(unittest.TestCase):
    def test_schedule_balances_all_cells_excludes_one_initial_cycle_and_is_deterministic(self):
        cases=study.schedule(10)
        self.assertEqual(len(cases),220)
        self.assertEqual(sum(c['warmup'] for c in cases),20)
        self.assertEqual(cases,study.schedule(10))
        for query in study.QUERIES:
            for backend in ('ec2','lambda'):
                for profile in (False,True):
                    rows=[c for c in cases if c['query']==query and c['backend']==backend and c['profile']==profile]
                    self.assertEqual(len(rows),11)
                    self.assertEqual(sum(not r['warmup'] for r in rows),10)
        with self.assertRaises(ValueError):study.schedule(0)

    def test_thread_summary_uses_sql_wall_time_and_keeps_all_four_cells(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/threads/collected'
            cases=study.schedule(1,study='threads');records=[]
            for case in cases:
                response=body(case)
                wall={('ec2',1):.2,('ec2',2):.1,('lambda',1):.24,('lambda',2):.2}[(case['backend'],case['threads'])]
                response['measurement']['sql_fetch_s']=wall
                records.append({**case,'valid':True,'client_s':.4,'response':response})
            study.save(root/'settings.json',{'study':'threads','cases':cases})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'threads')
            summary=study.read(folder/'runs/threads/summary.json')
            self.assertEqual(len(summary['cells']),20)
            self.assertAlmostEqual(summary['thread_scaling']['q6']['ec2_speedup'],2.)
            self.assertAlmostEqual(summary['thread_scaling']['q6']['lambda_speedup'],1.2)
            self.assertAlmostEqual(summary['cells']['lambda/threads-2/q6']['sql_cpu_per_wall'],.65)

    def test_controls_schedule_is_balanced_and_requires_exact_integer_answers(self):
        cases=study.schedule(20,study='controls')
        self.assertEqual(len(cases),210)
        self.assertEqual(sum(c['warmup'] for c in cases),10)
        for backend in ('ec2','lambda'):
            for query in study.CONTROLS:
                for threads in ((1,) if query=='minimal' else (1,2)):
                    selected=[c for c in cases if not c['warmup'] and c['backend']==backend and c['query']==query and c['threads']==threads]
                    self.assertEqual(len(selected),20)
        case=next(c for c in cases if c['query']=='cpu_scan');result=body(case)
        expected=study.control_answers()['cpu_scan'];result['result']['queries']['cpu_scan']=expected
        self.assertTrue(study.valid_result(result,case,expected))
        result['result']['queries']['cpu_scan']=[[expected[0][0]+1]]
        self.assertFalse(study.valid_result(result,case,expected))

    def test_controls_summary_separates_threads_and_excludes_cold_samples(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/controls/collected'
            cases=study.schedule(2,study='controls');records=[]
            for case in cases:
                response=body(case)
                response['sql_resources']={'input_blocks':0,'major_faults':0}
                if case['query']=='minimal':
                    response['configuration'].update(duckdb=None,memory_limit=None,fresh_connection=False)
                    response['measurement']['sql_fetch_s']=0.
                response['result']['queries'][case['query']]=study.control_answers()[case['query']]
                self.assertTrue(study.valid_result(response,case,study.control_answers()[case['query']]))
                records.append({**case,'valid':True,'client_s':.3,'response_bytes':500,'response':response})
            next(r for r in records if not r['warmup'] and r['query']=='minimal' and r['backend']=='lambda')['response']['environment']['first_request']=True
            study.save(root/'settings.json',{'study':'controls','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'controls')
            summary=study.read(folder/'runs/controls/summary.json')
            self.assertEqual(len(summary['cells']),10)
            self.assertEqual(summary['cells']['lambda/minimal/threads-1']['warm_samples'],1)
            self.assertEqual(summary['cells']['lambda/minimal/threads-1']['cold_samples'],1)
            self.assertAlmostEqual(summary['cells']['ec2/cpu_scan/threads-1']['sql_cpu_ms'],130.)

    def test_operator_schedule_profiles_each_thread_backend_query_and_balances_initials(self):
        cases=study.schedule(5,study='operators')
        self.assertEqual(len(cases),192)
        self.assertEqual(sum(c['warmup'] for c in cases),32)
        for query in study.OPERATOR_QUERIES:
            for backend in ('ec2','lambda'):
                for threads in (1,2):
                    for profile in (False,True):
                        rows=[c for c in cases if not c['warmup'] and c['query']==query and c['backend']==backend and c['threads']==threads and c['profile']==profile]
                        self.assertEqual(len(rows),5)
                        self.assertEqual(rows[0]['mode'],'memory' if query in study.CONTROLS else 'local')

    def test_operator_parser_uses_duckdb_2_timing_and_preserves_tree_shape(self):
        profile={'operator':[{'type':'RESULT_COLLECTOR','timing':.001,'extra_info':{},'children':[
            {'type':'TABLE_SCAN','timing':.2,'intermediate_rows':100,'extra_info':{'Table':'input'}}]}]}
        nodes=study.profile_operators(profile)
        self.assertEqual(nodes[1]['path'],'0/0')
        self.assertEqual(nodes[1]['timing_s'],.2)
        self.assertEqual(nodes[1]['rows'],100)
        changed=json.loads(json.dumps(profile));changed['operator'][0]['children'][0]['timing']=.8
        self.assertEqual(study.profile_signature(profile),study.profile_signature(changed))
        changed['operator'][0]['children'][0]['type']='FILTER'
        self.assertNotEqual(study.profile_signature(profile),study.profile_signature(changed))
        with self.assertRaises(ValueError):study.profile_operators({'operator':[]})

    def test_operator_summary_compares_stable_plans_and_keeps_both_profile_conditions(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/operators/collected'
            cases=study.schedule(1,study='operators');records=[]
            for case in cases:
                response=body(case)
                response['sql_cgroup']={'throttled_usec':2000,'nr_throttled':1}
                if case['profile']:
                    response['io']={'operator_profile':{'operator':[{'type':'TABLE_SCAN','timing':.05,'intermediate_rows':100,'extra_info':{}}],
                        'query':{'total_time':.1},'system':{'peak_temp_dir_size':0}}}
                records.append({**case,'valid':True,'client_s':.3,'response':response})
            study.save(root/'settings.json',{'study':'operators','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'operators')
            summary=study.read(folder/'runs/operators/summary.json')
            self.assertEqual(len(summary['cells']),32)
            self.assertTrue(all(c['same_stable_plan'] for c in summary['plan_comparisons'].values()))
            cell=summary['cells']['ec2/q1/threads-2/profile-True']
            self.assertEqual(cell['cgroup_throttled_ms'],2.)
            self.assertEqual(cell['operators'][0]['mean_timing_ms'],50.)
            self.assertTrue((folder/'runs/operators/operators.md').exists())

    def test_native_schedule_is_serial_balanced_and_keeps_one_initial_sample_per_cell(self):
        cases=study.schedule(10,study='native')
        self.assertEqual(len(cases),110);self.assertEqual(sum(c['warmup'] for c in cases),10)
        for backend in ('ec2','lambda'):
            for query in study.NATIVE_CASES:
                self.assertEqual(sum(not c['warmup'] and c['backend']==backend and c['query']==query for c in cases),10)
        self.assertTrue(all(c['threads']==1 and c['profile'] is False and c['mode']=='native' for c in cases))

    def test_native_validation_checks_exact_checksum_steps_and_all_file_hashes(self):
        case=study.schedule(1,study='native')[0];case.update(library_sha256='library',native_files={'calibration.so':'library'})
        case['query']='native_arithmetic'
        response={'query':'native_arithmetic','result':{'checksum':123},
                  'configuration':{'mode':'native','threads':1,'profile':False,'library_sha256':'library',
                       'steps':50000000,'working_set_bytes':0,'files':case['native_files']},
                  'environment':{'first_request':False},'app_handler_s':.2,
                  'measurement':{'setup_s':.01,'native_s':.1,'user_cpu_s':.099,'system_cpu_s':0.}}
        self.assertTrue(study.valid_result(response,case,123))
        self.assertFalse(study.valid_result(response,case,124))
        response['configuration']['steps']=1
        self.assertFalse(study.valid_result(response,case,123))

    def test_native_summary_uses_only_timed_loop_and_keeps_all_working_sets(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/native/collected';cases=study.schedule(1,study='native');records=[]
            for case in cases:
                case['native_files']={'calibration.so':'library'}
                response={'environment':{'first_request':False},'configuration':{'steps':2000000,'working_set_bytes':32768},
                          'measurement':{'native_s':.1 if case['backend']=='ec2' else .2,'user_cpu_s':.1,'system_cpu_s':0.,'setup_s':1.},
                          'resources':{'major_faults':0,'input_blocks':0}}
                records.append({**case,'valid':True,'client_s':2.,'response':response})
            study.save(root/'settings.json',{'study':'native','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'native')
            summary=study.read(folder/'runs/native/summary.json')
            self.assertEqual(len(summary['cells']),10)
            self.assertTrue(all(v==2. for v in summary['lambda_over_ec2'].values()))
            self.assertEqual(summary['cells']['ec2/native_arithmetic']['native_ms'],100.)

    def test_expression_schedule_keeps_single_thread_and_balances_profiles_backends(self):
        cases=study.schedule(10,study='expressions')
        self.assertEqual(len(cases),176);self.assertEqual(sum(c['warmup'] for c in cases),16)
        for query in study.EXPRESSION_CASES:
            for backend in ('ec2','lambda'):
                for profile in (False,True):
                    self.assertEqual(sum(not c['warmup'] and c['query']==query and c['backend']==backend and c['profile']==profile for c in cases),10)
        self.assertTrue(all(c['threads']==1 and c['mode']=='memory' for c in cases))

    def test_expression_summary_reports_exact_pairs_without_empty_two_thread_cells(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/expressions/collected';cases=study.schedule(1,study='expressions');records=[]
            for case in cases:
                response=body(case)
                if case['query'] in ('expr_mod32','expr_mod97'):response['measurement']['sql_fetch_s']=.2
                if case['profile']:response['io']={'operator_profile':{'operator':[{'type':'PROJECTION','timing':.05,'extra_info':{}}]}}
                response['result']['queries'][case['query']]=study.expression_answers()[case['query']]
                self.assertTrue(study.valid_result(response,case,study.expression_answers()[case['query']]))
                records.append({**case,'valid':True,'client_s':.3,'response':response})
            study.save(root/'settings.json',{'study':'expressions','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'expressions')
            summary=study.read(folder/'runs/expressions/summary.json')
            self.assertEqual(len(summary['cells']),16)
            self.assertTrue(all('threads-1' in key for key in summary['cells']))
            self.assertEqual(summary['expression_comparisons']['lambda/expr_mod97']['speedup'],2.)
            self.assertEqual(summary['expression_backend_ratios']['expr_mul97'],1.)

    def test_remaining_operator_schedule_covers_only_missing_queries_and_balances_cells(self):
        cases=study.schedule(5,study='operators-remaining')
        self.assertEqual(len(cases),144);self.assertEqual(sum(c['warmup'] for c in cases),24)
        self.assertEqual({c['query'] for c in cases},{'q6','q3','q12'})
        self.assertTrue(all(c['mode']=='local' for c in cases))
        for query in study.REMAINING_OPERATOR_QUERIES:
            for backend in ('ec2','lambda'):
                for threads in (1,2):
                    for profile in (False,True):
                        self.assertEqual(sum(not c['warmup'] and c['query']==query and c['backend']==backend and c['threads']==threads and c['profile']==profile for c in cases),5)

    def test_remaining_operator_summary_preserves_old_study_and_excludes_unrequested_queries(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/remaining/collected';cases=study.schedule(1,study='operators-remaining');records=[]
            for case in cases:
                response=body(case)
                if case['profile']:
                    response['io']={'operator_profile':{'operator':[{'type':'TABLE_SCAN','timing':.05,'intermediate_rows':100,'extra_info':{}}]}}
                records.append({**case,'valid':True,'client_s':.3,'response':response})
            study.save(root/'settings.json',{'study':'operators-remaining','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'remaining')
            summary=study.read(folder/'runs/remaining/summary.json')
            self.assertEqual(len(summary['cells']),24)
            self.assertEqual(len(summary['plan_comparisons']),6)
            self.assertEqual({key.split('/')[1] for key in summary['cells']},{'q6','q3','q12'})
            self.assertEqual(study.OPERATOR_QUERIES,('cpu_scan','cpu_group','q1','q21'))

    def test_scan_paths_schedule_matches_data_queries_with_one_thread_and_both_profiles(self):
        cases=study.schedule(5,study='scan-paths')
        self.assertEqual(len(cases),144);self.assertEqual(sum(c['warmup'] for c in cases),24)
        self.assertEqual({c['mode'] for c in cases},{'local','materialized'})
        self.assertTrue(all(c['threads']==1 for c in cases))
        for query in study.REMAINING_OPERATOR_QUERIES:
            for backend in ('ec2','lambda'):
                for mode in ('local','materialized'):
                    for profile in (False,True):
                        self.assertEqual(sum(not c['warmup'] and c['query']==query and c['backend']==backend and c['mode']==mode and c['profile']==profile for c in cases),5)

    def test_scan_path_summary_separates_setup_from_sql_and_keeps_both_formats(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/scan/collected';cases=study.schedule(1,study='scan-paths');records=[]
            for case in cases:
                response=body(case);response['sql_resources']={'major_faults':0,'input_blocks':0}
                response['measurement']['sql_fetch_s']=(.2 if case['mode']=='local' else .1)*(1.5 if case['backend']=='lambda' else 1.)
                response['measurement']['setup_s']=.01 if case['mode']=='local' else 1.
                response['app_handler_s']=2.
                if case['profile']:response['io']={'operator_profile':{'operator':[{'type':'TABLE_SCAN','timing':.05,'extra_info':{}}]}}
                records.append({**case,'valid':True,'client_s':2.1,'response':response})
            study.save(root/'settings.json',{'study':'scan-paths','cases':cases,'lambda_memory_mib':3008})
            study.save(root/'status.json',{'state':'complete'})
            (root/'records.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in records))
            with patch('sys.stdout',new=io.StringIO()):study.summarize(folder,'scan')
            summary=study.read(folder/'runs/scan/summary.json')
            self.assertEqual(len(summary['cells']),24)
            self.assertAlmostEqual(summary['comparisons']['q6']['parquet_gap_ms'],100.)
            self.assertAlmostEqual(summary['comparisons']['q6']['materialized_gap_ms'],50.)
            self.assertEqual(summary['cells']['ec2/q6/materialized/profile-False']['setup_ms'],1000.)
            self.assertEqual(len(summary['plan_comparisons']),6)

    def test_validation_checks_answers_configuration_and_finite_phase_measurements(self):
        case=study.schedule(1)[0];result=body(case)
        self.assertTrue(study.valid_result(result,case,[['1']]))
        for value in (float('nan'),float('inf'),2):
            result['result']['queries'][case['query']]=[[value]]
            self.assertFalse(study.valid_result(result,case,[['1']]))
        result=body(case);result['configuration']['profile']=not case['profile']
        self.assertFalse(study.valid_result(result,case,[['1']]))
        result=body(case);result['measurement']['sql_fetch_s']=-1
        self.assertFalse(study.valid_result(result,case,[['1']]))

    def test_lambda_native_report_and_unknown_fields(self):
        report='REPORT RequestId: id\tDuration: 123.45 ms\tBilled Duration: 200 ms\tMemory Size: 2048 MB\tInit Duration: 70.1 ms'
        self.assertEqual(study.native_report(report),{'execution_ms':123.45,'billed_ms':200.,'initialization_ms':70.1})
        self.assertEqual(study.native_report('')['execution_ms'],None)

    def test_request_does_not_retry_an_unknown_outcome(self):
        lam=Mock();lam.invoke.side_effect=TimeoutError('unknown')
        case={'query':'q6','profile':False,'mode':'s3','backend':'lambda'}
        output=study.request(case,lam,Mock(),{'function_name':'fixture'},'not-persisted')
        self.assertTrue(output['failure']);lam.invoke.assert_called_once()
        self.assertNotIn('not-persisted',json.dumps(output))

    def test_remote_stops_at_failure_preserves_attempt_and_refuses_replay(self):
        with tempfile.TemporaryDirectory() as temp:
            job=Path(temp);cases=study.schedule(1)[:3]
            config={'region':'us-east-1','bucket':'bucket','function_name':'function','secret_id':'secret',
                    'server_endpoint':'http://10.0.0.4:8080'}
            settings={'sources':{},'manifest_sha256':'manifest','function_sha256':'zip','cases':cases,
                      'expected':{q:[['1']] for q in study.QUERIES},'report_prefix':'reports/test/'}
            study.save(job/'settings.json',settings)
            original=study.read
            def read(path):return config if str(path)=='/opt/sebs-overhead/config.json' else original(path)
            client=Mock();client.get_function_configuration.return_value={'CodeSha256':'zip','MemorySize':2048}
            client.get_secret_value.return_value={'SecretString':'token'}
            opener=Mock();opener.open.return_value=io.BytesIO(json.dumps({'runtime':{'source_sha256':{},'manifest_sha256':'manifest'}}).encode())
            successful={'failure':False,'client_s':.3,'response':body(cases[0]),'native_lambda':None}
            calls=Mock(side_effect=[successful,{'failure':True,'client_s':.2,'error_type':'TimeoutError'}])
            fake_runtime=type('Runtime',(),{'runtime':staticmethod(lambda:{'source_sha256':{},'manifest_sha256':'manifest'})})
            with patch.object(study,'read',side_effect=read),patch('boto3.client',return_value=client),\
                 patch.object(study.urllib.request,'build_opener',return_value=opener),\
                 patch.dict(sys.modules,{'duckdb_overhead_runtime':fake_runtime}),patch.object(study,'request',calls):
                with self.assertRaisesRegex(RuntimeError,'no query retried'):study.remote(job)
                with self.assertRaisesRegex(ValueError,'already started'):study.remote(job)
            state=original(job/'status.json')
            self.assertEqual(state['state'],'failed');self.assertEqual(state['completed'],2)
            self.assertEqual(len((job/'records.jsonl').read_text().splitlines()),2)
            self.assertEqual(calls.call_count,2)
            client.upload_file.assert_called()
            self.assertEqual(client.upload_file.call_args.args[-1],'reports/test/status.json')

    def test_launcher_refuses_unresolved_active_run_before_download_or_execution(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            study.save(root/'config.json',{'region':'us-east-1'})
            study.save(root/'jobs/active.json',{'run_id':'old'})
            study.save(root/'jobs/old/status.json',{'state':'failed'})
            program=study.LAUNCH.replace('__REQUEST__',repr({'run_id':'new'})).replace('/opt/sebs-overhead',temp)
            ast.parse(program)
            with patch('boto3.client') as client:
                with self.assertRaisesRegex(RuntimeError,'unresolved'):exec(program,{})
                client.assert_not_called()
            self.assertFalse((root/'jobs/new').exists())

    def test_submission_checkpoint_precedes_control_call_and_blocks_duplicate_start(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp)
            study.save(folder/'readiness/latest.json',{'all_ready':True})
            study.save(folder/'build/build-status.json',{'sources':{},'manifest_sha256':'manifest'})
            study.save(folder/'deployment-artifact.json',{'sha256':'a'*64,'adapter_sha256':'adapter'})
            def submit(*args):
                self.assertTrue((folder/'runs/test/submission.json').exists())
                self.assertTrue((folder/'runs/test/settings.json').exists())
                raise TimeoutError('control outcome unknown')
            client=Mock();client.get_function_configuration.return_value={'MemorySize':2048,'State':'Active',
                'LastUpdateStatus':'Successful','CodeSha256':__import__('base64').b64encode(bytes.fromhex('a'*64)).decode()}
            with patch.object(study,'host',return_value=({'bucket':'bucket','region':'us-east-1','function_name':'function'},Mock(),{'DriverId':'driver'})),\
                 patch('boto3.client',return_value=client),patch.object(study,'official_answers',return_value={}),patch.object(study,'ssm_command',side_effect=submit) as command:
                with self.assertRaises(TimeoutError):study.start(folder,'test',1)
                with self.assertRaisesRegex(ValueError,'already recorded'):study.start(folder,'test',1)
                self.assertEqual(command.call_count,1)

    def test_summary_retains_initial_and_cold_records_but_excludes_them_from_warm_means(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/test/collected';cases=study.schedule(1)
            study.save(root/'settings.json',{'cases':cases})
            study.save(root/'status.json',{'state':'complete'})
            rows=[]
            for case in cases:
                output=body(case)
                if not case['warmup'] and case['backend']=='lambda' and case['query']=='q1' and not case['profile']:
                    output['environment']['first_request']=True
                rows.append({**case,'valid':True,'client_s':.3,'response':output,'native_lambda':None})
            (root/'records.jsonl').write_text('\n'.join(json.dumps(r) for r in rows)+'\n')
            study.summarize(folder,'test')
            result=study.read(folder/'runs/test/summary.json')
            self.assertEqual(result['validated'],40)
            self.assertEqual(result['excluded_initial_requests'],20)
            self.assertEqual(result['cells']['lambda/profile-False/q1']['warm_samples'],0)
            self.assertEqual(result['cells']['lambda/profile-False/q1']['cold_or_initial_samples'],1)
            self.assertAlmostEqual(result['cells']['ec2/profile-False/q1']['sql_ms'],100)
            self.assertEqual(len((root/'records.jsonl').read_text().splitlines()),40)

    def test_local_s3_design_keeps_profiling_off_and_balances_modes(self):
        cases=study.schedule(10,study='local-vs-s3')
        self.assertEqual(len(cases),220)
        self.assertTrue(all(not c['profile'] for c in cases))
        for mode in ('s3','local'):
            self.assertEqual(sum(c['mode']==mode and not c['warmup'] for c in cases),100)

    def test_thread_design_keeps_local_data_and_profiling_fixed(self):
        cases=study.schedule(10,study='threads')
        self.assertEqual(len(cases),220)
        self.assertTrue(all(c['mode']=='local' and not c['profile'] for c in cases))
        for backend in ('ec2','lambda'):
            for query in study.QUERIES:
                for threads in (1,2):
                    self.assertEqual(sum(not c['warmup'] and c['backend']==backend and c['query']==query
                                         and c['threads']==threads for c in cases),10)
        case=cases[0];answer=body(case)
        self.assertTrue(study.valid_result(answer,case,[['1']]))
        answer['configuration']['threads']=3-case['threads']
        self.assertFalse(study.valid_result(answer,case,[['1']]))

    def test_local_cache_miss_is_preserved_but_excluded_from_warm_latency(self):
        with tempfile.TemporaryDirectory() as temp:
            folder=Path(temp);root=folder/'runs/local/collected';cases=study.schedule(1,study='local-vs-s3')
            study.save(root/'settings.json',{'cases':cases,'study':'local-vs-s3'})
            study.save(root/'status.json',{'state':'complete'})
            rows=[]
            for case in cases:
                result=body(case)
                if case['backend']=='lambda' and case['query']=='q1' and case['mode']=='local':
                    result['preparation']['cache_hit']=False
                rows.append({**case,'response':result,'valid':True,'client_s':.3,'native_lambda':None})
            (root/'records.jsonl').write_text('\n'.join(json.dumps(r) for r in rows)+'\n')
            study.summarize(folder,'local')
            cell=study.read(folder/'runs/local/summary.json')['cells']['lambda/mode-local/q1']
            self.assertEqual(cell['warm_samples'],0)
            self.assertEqual(cell['cache_miss_samples'],1)
            self.assertEqual(cell['cold_or_initial_samples'],0)


if __name__=='__main__':unittest.main()
